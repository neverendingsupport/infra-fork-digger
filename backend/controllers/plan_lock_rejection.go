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
func performCommentPlanLocks(ctx context.Context, event *github.IssueCommentEvent, orgID uint, appID int64, gh *ghci.GithubService, head string, config *digger_config.DiggerConfig, projects []digger_config.Project, jobs []scheduler.Job) error {
	return performCommentPlanLocksOn(ctx, models.DB, event, orgID, appID, gh, head, config, projects, jobs)
}

func performCommentPlanLocksOn(ctx context.Context, db *models.Database, event *github.IssueCommentEvent, orgID uint, appID int64, gh *ghci.GithubService, head string, config *digger_config.DiggerConfig, projects []digger_config.Project, jobs []scheduler.Job) error {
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
	ctx, cancel := context.WithTimeout(ctx, backendlocking.RepositoryLockTimeout)
	defer cancel()
	if !config.PrLocks {
		return admit(&models.Database{GormDB: db.GormDB.WithContext(ctx)})
	}
	pr := event.Issue.GetNumber()
	repo := event.Repo.GetFullName()
	var conflictErr error
	err = db.WithRepositoryPRLocks(ctx, repo, backendlocking.RepositoryLockTimeout, func(tx *models.Database) error {
		if err := tx.GormDB.Exec("SAVEPOINT plan_project_locks").Error; err != nil {
			return err
		}
		holder := &planLockHolder{GithubService: gh, ctx: ctx}
		lockErr := backendlocking.PerformProjectLocks(tx, config, orgID, holder, repo, pr, projects, scheduler.DiggerCommandPlan)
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
		saved, err := recordPlanLockRejection(ctx, tx, event, *source, orgID, appID, gh, head, conflict, holder.snapshot, jobs)
		if err != nil {
			return err
		}
		if !saved {
			return lockErr
		}
		conflictErr = lockErr
		return nil
	})
	if err != nil {
		return err
	}
	return conflictErr
}

// planLockHolder retains the GitHub response that produced the lock decision.
// Each lock check still observes the provider, including after a stale lock.
type planLockHolder struct {
	*ghci.GithubService
	ctx      context.Context
	snapshot *github.PullRequest
}

func (h *planLockHolder) IsClosed(number int) (bool, error) {
	pr, _, err := h.Client.PullRequests.Get(h.ctx, h.Owner, h.RepoName, number)
	h.snapshot = pr
	// Preserve the observation for conflict provenance. Closed is not
	// sufficient to take a previous holder's project in the GitHub backend.
	return false, err
}

func openPlanPR(pr *github.PullRequest, number int, repo string, repositoryID int64) bool {
	base := pr.GetBase().GetRepo()
	return pr.GetNumber() == number && pr.GetState() == "open" && base.GetID() == repositoryID && base.GetFullName() == repo
}

// recordPlanLockRejection runs after project-lock rollback and before the
// repository lock is released. Uncertain provider observations cannot qualify.
func recordPlanLockRejection(ctx context.Context, tx *models.Database, event *github.IssueCommentEvent, source models.GitHubCommandSource, orgID uint, appID int64, gh *ghci.GithubService, head string, conflict locking.ProjectLockConflict, holder *github.PullRequest, jobs []scheduler.Job) (bool, error) {
	repo, pr := event.Repo.GetFullName(), event.Issue.GetNumber()
	comment := event.Comment
	match := qualifiedPlan.FindStringSubmatch(comment.GetBody())
	if match == nil || (match[1] != "" && match[1] != conflict.Project) || comment.CreatedAt == nil || comment.UpdatedAt == nil ||
		!comment.CreatedAt.Equal(*comment.UpdatedAt) || conflict.Holder <= 0 || conflict.Holder == pr ||
		appID <= 0 || event.Installation.GetID() <= 0 || conflict.Namespace != repo ||
		!slices.ContainsFunc(jobs, func(j scheduler.Job) bool { return j.ProjectName == conflict.Project }) ||
		!openPlanPR(holder, conflict.Holder, repo, source.RepositoryID) {
		return false, nil
	}

	requester, _, err := gh.Client.PullRequests.Get(ctx, gh.Owner, gh.RepoName, pr)
	if err != nil {
		slog.Warn("digger.plan.lock_rejection_lookup_failed", "source_comment_id", source.CommentID, "pr", pr, "error", err)
		return false, nil
	}
	if !openPlanPR(requester, pr, repo, source.RepositoryID) || head == "" || requester.GetHead().GetSHA() != head {
		return false, nil
	}
	receipt := models.CommandRejection{CommandProvenanceOrigin: models.CommandProvenanceOrigin{
		RepositoryID: source.RepositoryID, SourceCommentID: source.CommentID, BodySHA256: source.BodySHA256,
		RepoFullName: repo, PrNumber: pr, CommitSHA: head, Command: scheduler.DiggerCommandPlan},
		AppID: appID, InstallationID: event.Installation.GetID(), Project: conflict.Project, LockHolderPR: conflict.Holder,
		ProposedJobCount: len(jobs), SourceCreatedAt: &comment.CreatedAt.Time}
	saved, err := tx.RejectLockedPlan(orgID, receipt)
	slog.Debug("digger.plan.lock_rejection_evaluated", "source_comment_id", source.CommentID, "project", conflict.Project, "lock_holder_pr", conflict.Holder, "saved_in_transaction", saved, "error", err)
	return saved, err
}
