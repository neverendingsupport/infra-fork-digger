package controllers

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"slices"

	backendlocking "github.com/diggerhq/digger/backend/locking"
	"github.com/diggerhq/digger/backend/models"
	ghci "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/locking"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/go-github/v61/github"
)

var qualifiedPlan = regexp.MustCompile(`(?i)^\s*digger[ \t]+plan(?:[ \t]+-p[ \t]+([a-z0-9_.-]+))?\s*$`)
var errCommentPlanFenced = errors.New("source comment permanently rejected before dispatch")

// performCommentPlanLocks commits admission before job checks or dispatch.
// Only this comment entry point can publish a receipt for a lock conflict.
func performCommentPlanLocks(event *github.IssueCommentEvent, orgID uint, appID int64, gh *ghci.GithubService, head string, prLocks bool, projects []digger_config.Project, jobs []scheduler.Job) error {
	source, err := githubCommandSource(event)
	if err != nil {
		return err
	}
	admit := func(db *models.Database) error {
		admitted, err := db.AdmitCommentCommand(*source)
		if err == nil && !admitted {
			return errCommentPlanFenced
		}
		return err
	}
	if !prLocks {
		return admit(models.DB)
	}
	pr := event.Issue.GetNumber()
	repo := event.Repo.GetFullName()
	ctx, cancel := context.WithTimeout(context.Background(), backendlocking.RepositoryLockTimeout)
	defer cancel()
	var conflictErr error
	err = models.DB.WithRepositoryPRLocks(ctx, repo, backendlocking.RepositoryLockTimeout, func(tx *models.Database) error {
		if err := tx.GormDB.Exec("SAVEPOINT plan_project_locks").Error; err != nil {
			return err
		}
		lockErr := backendlocking.PerformProjectLocks(tx, orgID, gh, repo, pr, projects, scheduler.DiggerCommandPlan)
		if lockErr == nil {
			return admit(tx)
		}
		var conflict locking.ProjectLockConflict
		if !errors.As(lockErr, &conflict) {
			return lockErr
		}
		if err := tx.GormDB.Exec("ROLLBACK TO SAVEPOINT plan_project_locks").Error; err != nil {
			return err
		}
		conflictErr = lockErr
		return recordPlanLockRejection(ctx, tx, event, *source, orgID, appID, gh, head, conflict, jobs)
	})
	if err != nil {
		return err
	}
	return conflictErr
}

// recordPlanLockRejection runs after project-lock rollback and before the
// repository lock is released. Uncertain provider observations cannot qualify.
func recordPlanLockRejection(ctx context.Context, tx *models.Database, event *github.IssueCommentEvent, source models.GitHubCommandSource, orgID uint, appID int64, gh *ghci.GithubService, head string, conflict locking.ProjectLockConflict, jobs []scheduler.Job) error {
	repo, pr := event.Repo.GetFullName(), event.Issue.GetNumber()
	comment := event.Comment
	match := qualifiedPlan.FindStringSubmatch(comment.GetBody())
	if match == nil || (match[1] != "" && match[1] != conflict.Project) || comment.CreatedAt == nil || comment.UpdatedAt == nil ||
		!comment.CreatedAt.Equal(*comment.UpdatedAt) || conflict.Holder <= 0 || conflict.Holder == pr ||
		appID <= 0 || event.Installation.GetID() <= 0 || conflict.Namespace != repo ||
		!slices.ContainsFunc(jobs, func(j scheduler.Job) bool { return j.ProjectName == conflict.Project }) {
		return nil
	}

	// IsClosed also returns false for an omitted state. Verify explicit open
	// state and repository identity on both PRs, and the head used for jobs.
	for _, number := range []int{conflict.Holder, pr} {
		snapshot, _, err := gh.Client.PullRequests.Get(ctx, gh.Owner, gh.RepoName, number)
		if err != nil {
			return err
		}
		base := snapshot.GetBase().GetRepo()
		if snapshot.GetNumber() != number || base.GetID() != source.RepositoryID || base.GetFullName() != repo ||
			snapshot.GetState() != "open" || (number == pr && (head == "" || snapshot.GetHead().GetSHA() != head)) {
			return nil
		}
	}
	receipt := models.CommandRejection{CommandProvenanceOrigin: models.CommandProvenanceOrigin{
		RepositoryID: source.RepositoryID, SourceCommentID: source.CommentID, BodySHA256: source.BodySHA256,
		RepoFullName: repo, PrNumber: pr, CommitSHA: head, Command: scheduler.DiggerCommandPlan},
		AppID: appID, InstallationID: event.Installation.GetID(), Project: conflict.Project, LockHolderPR: conflict.Holder,
		ProposedJobCount: len(jobs), SourceCreatedAt: &comment.CreatedAt.Time}
	saved, err := tx.RejectLockedPlan(orgID, receipt)
	slog.Debug("digger.plan.lock_rejection_evaluated", "source_comment_id", source.CommentID, "project", conflict.Project, "lock_holder_pr", conflict.Holder, "saved_in_transaction", saved, "error", err)
	return err
}
