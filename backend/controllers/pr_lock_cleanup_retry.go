package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	backendlocking "github.com/diggerhq/digger/backend/locking"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	githubci "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/google/go-github/v61/github"
)

const prCleanupTick = 15 * time.Second
const prCleanupPageSize = 10

var errPRUnlockAlreadyDone = errors.New("PR unlock intent already completed")

func newPRLockCleanup(scope models.PRUnlockScope, repositoryID int64, pull *github.PullRequest, commentID int64) (models.PRLockCleanup, error) {
	intent := models.PRLockCleanup{
		OrganisationID: scope.OrganisationID, InstallationID: scope.InstallationID, RepositoryID: repositoryID,
		Repo: scope.Repo, Number: scope.Number, HeadSHA: pull.GetHead().GetSHA(), SourceCommentID: commentID,
	}
	source := fmt.Sprintf("comment/%d", commentID)
	if commentID == 0 {
		if pull.GetState() != "closed" || pull.GetClosedAt().IsZero() {
			return models.PRLockCleanup{}, models.ErrPRUnlockWorkUnverified
		}
		closed := pull.GetClosedAt().UTC()
		now := time.Now().UTC()
		intent.ClosedAt, intent.DueAt = &closed, &now
		if pull.GetMerged() {
			intent.MergeSHA = pull.GetMergeCommitSHA()
		}
		source = fmt.Sprintf("closed/%s/%s/%s", closed.Format(time.RFC3339Nano), intent.HeadSHA, intent.MergeSHA)
	}
	input := fmt.Sprintf("%d/%d/%d/%d/%s", scope.OrganisationID, scope.InstallationID, repositoryID, scope.Number, source)
	hash := sha256.Sum256([]byte(input))
	intent.Key = hex.EncodeToString(hash[:])
	return intent, nil
}

func recordPRLockCleanup(ctx context.Context, db *models.Database, scope models.PRUnlockScope, repositoryID int64, pull *github.PullRequest, commentID int64) (*models.PRLockCleanup, error) {
	intent, err := newPRLockCleanup(scope, repositoryID, pull, commentID)
	if err != nil {
		return nil, err
	}
	return db.RecordPRLockCleanup(ctx, intent, scope)
}

// stageSignedPRClose runs after signature verification and before HTTP 202.
// It uses the local active installation and persists minimal closure identity.
func stageSignedPRClose(ctx context.Context, event *github.PullRequestEvent, appID int64) error {
	if event.GetAction() != "closed" {
		return nil
	}
	repo, pull, installationID := event.GetRepo(), event.GetPullRequest(), event.GetInstallation().GetID()
	if repo.GetID() <= 0 || repo.GetFullName() == "" || pull.GetNumber() <= 0 || installationID <= 0 ||
		!prWorkCommit.MatchString(pull.GetHead().GetSHA()) ||
		(pull.GetMerged() && !prWorkCommit.MatchString(pull.GetMergeCommitSHA())) {
		return models.ErrPRUnlockWorkUnverified
	}
	recordCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	db := &models.Database{GormDB: models.DB.GormDB.WithContext(recordCtx)}
	registered, err := db.GetRepoByInstallationIdAndRepoFullName(installationID, repo.GetFullName())
	if err != nil || registered == nil || registered.GithubAppId != appID {
		return err
	}
	scope := models.PRUnlockScope{
		OrganisationID: registered.OrganisationID, InstallationID: installationID, Repo: repo.GetFullName(), Number: pull.GetNumber(),
	}
	intent, err := newPRLockCleanup(scope, repo.GetID(), pull, 0)
	if err != nil {
		return err
	}
	intent.DefaultBranch = repo.GetDefaultBranch()
	return db.StagePRClose(recordCtx, intent)
}

func applyRecordedPRUnlock(ctx context.Context, db *models.Database, gh *githubci.GithubService, intent *models.PRLockCleanup, pull *github.PullRequest, now time.Time) (int64, error) {
	if intent == nil {
		return 0, models.ErrPRUnlockWorkUnverified
	}
	if intent.CompletedAt != nil {
		return 0, errPRUnlockAlreadyDone
	}
	if pull.GetHead().GetSHA() != intent.HeadSHA {
		return 0, models.ErrPRUnlockChanged
	}
	scope, err := intent.Scope()
	if err != nil {
		return 0, err
	}
	var count int64
	var releaseErr error
	if pull.GetState() == "closed" {
		// Digger learns about a run only from the run's own reports, so a run
		// cancelled before its first report never looks finished. A closed PR
		// doesn't wait for its runs, and the scheduler starts none of them.
		releaseCtx, cancel := context.WithTimeout(ctx, backendlocking.RepositoryLockTimeout)
		defer cancel()
		count, releaseErr = db.DeletePRLocks(releaseCtx, backendlocking.RepositoryLockTimeout, scope)
	} else {
		count, releaseErr = releaseOpenPRLocks(ctx, db, gh, scope, intent.RepositoryID, pull)
	}
	if releaseErr == nil {
		return count, db.FinishPRLockCleanup(ctx, intent.Key, now)
	}
	if intent.ClosedAt != nil {
		storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := db.DeferPRLockCleanup(storeCtx, intent, now); err != nil {
			return 0, fmt.Errorf("record native close retry: %w", err)
		}
	}
	return 0, releaseErr
}

func authorizedCommentPRUnlock(ctx context.Context, gh *githubci.GithubService, scope models.PRUnlockScope, repositoryID int64, observed *github.PullRequest, event *github.IssueCommentEvent, policy *digger_config.DiggerConfig) (int64, error) {
	commentID := event.GetComment().GetID()
	if commentID <= 0 {
		return 0, models.ErrPRUnlockWorkUnverified
	}
	db, release, err := acquirePRWork(ctx, scope.OrganisationID, scope.Repo, scope.Number)
	if err != nil {
		return 0, err
	}
	defer release()
	current, err := readPRWorkState(ctx, gh, scope.Repo, repositoryID, scope.Number)
	if err != nil {
		return 0, err
	}
	if observed.GetState() != current.GetState() || observed.GetHead().GetSHA() != current.GetHead().GetSHA() ||
		(observed.GetState() == "closed" && !samePRClosure(observed, current)) {
		return 0, models.ErrPRUnlockChanged
	}
	if err := authorizePRUnlock(ctx, gh, event, current, policy); err != nil {
		return 0, err
	}
	if current.GetState() == "closed" {
		// The close webhook may be late or lost. Record the close first, so
		// the PR's waiting jobs can't start once its locks are gone.
		closure, err := newPRLockCleanup(scope, repositoryID, current, 0)
		if err != nil {
			return 0, err
		}
		closure.DefaultBranch = event.GetRepo().GetDefaultBranch()
		if err := db.StagePRClose(ctx, closure); err != nil {
			return 0, err
		}
	}
	return finishOrRetryPRUnlock(ctx, db, gh, scope, repositoryID, current, commentID)
}

func finishOrRetryPRUnlock(ctx context.Context, db *models.Database, gh *githubci.GithubService, scope models.PRUnlockScope, repositoryID int64, pull *github.PullRequest, commentID int64) (int64, error) {
	intent, err := recordPRLockCleanup(ctx, db, scope, repositoryID, pull, commentID)
	if err != nil {
		return 0, err
	}
	return applyRecordedPRUnlock(ctx, db, gh, intent, pull, time.Now().UTC())
}

// RunPRLockCleanupRetries uses the serving process lifecycle. The due records
// are in PostgreSQL, so replacement or multiple replicas require no handoff.
func (d DiggerController) RunPRLockCleanupRetries(ctx context.Context) {
	ticker := time.NewTicker(prCleanupTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			d.retryDuePRLockCleanups(ctx, now.UTC())
		}
	}
}

func (d DiggerController) retryDuePRLockCleanups(ctx context.Context, now time.Time) {
	pageCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	intents, err := models.DB.DuePRLockCleanups(pageCtx, now, prCleanupPageSize)
	if err != nil {
		slog.Warn("Could not list due PR lock cleanups", "error", err)
		return
	}
	for _, intent := range intents {
		if pageCtx.Err() != nil {
			return
		}
		if err := d.retryPRLockCleanup(pageCtx, intent, now); err != nil {
			slog.Info("Digger PR cleanup still pending", "repo", intent.Repo, "pr", intent.Number, "attempt", intent.Attempt, "error", err)
		}
	}
}

func (d DiggerController) retryPRLockCleanup(ctx context.Context, candidate models.PRLockCleanup, now time.Time) error {
	lockCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	db, release, err := models.DB.AcquirePRWorkFence(lockCtx, candidate.OrganisationID, candidate.Repo, candidate.Number)
	if err != nil {
		return err
	}
	defer release()
	intent, err := db.GetPRLockCleanup(ctx, candidate.Key)
	if err != nil || intent == nil || intent.CompletedAt != nil || intent.DueAt == nil ||
		intent.ClosedAt == nil || intent.DueAt.After(now) {
		return err
	}

	scope := models.PRUnlockScope{
		OrganisationID: intent.OrganisationID, InstallationID: intent.InstallationID,
		Repo: intent.Repo, Number: intent.Number,
	}
	if intent.LockIDs != nil {
		scope, err = intent.Scope()
		if err != nil {
			return err
		}
	}
	owned, err := db.HasPRUnlockRows(ctx, scope)
	if err != nil {
		return err
	}
	if !owned {
		return db.FinishPRLockCleanup(ctx, intent.Key, now)
	}

	owner, repository, ok := strings.Cut(intent.Repo, "/")
	if !ok || owner == "" || repository == "" {
		return models.ErrPRUnlockWorkUnverified
	}
	gh, _, err := utils.GetGithubService(d.GithubClientProvider, intent.InstallationID, intent.Repo, owner, repository)
	if err != nil {
		if storeErr := db.DeferPRLockCleanup(ctx, intent, now); storeErr != nil {
			return storeErr
		}
		return err
	}
	pull, err := readPRWorkState(ctx, gh, intent.Repo, intent.RepositoryID, intent.Number)
	if err != nil {
		if storeErr := db.DeferPRLockCleanup(ctx, intent, now); storeErr != nil {
			return storeErr
		}
		return err
	}
	if pull.GetState() != "closed" || !pull.GetClosedAt().Time.Equal(*intent.ClosedAt) ||
		pull.GetHead().GetSHA() != intent.HeadSHA || pull.GetMerged() != (intent.MergeSHA != "") ||
		(pull.GetMerged() && pull.GetMergeCommitSHA() != intent.MergeSHA) {
		return db.FinishPRLockCleanup(ctx, intent.Key, now)
	}
	if intent.LockIDs == nil {
		// The HTTP path staged identity only. A process can restart before
		// the original handler ever acquired the PR fence or read policy.
		unlockOnly, err := closeIsUnlockOnly(ctx, gh, pull, intent.DefaultBranch)
		if err != nil {
			return deferPRLockCleanup(ctx, db, intent, now, err)
		}
		if !unlockOnly {
			return db.FinishPRLockCleanup(ctx, intent.Key, now)
		}
		intent, err = db.RecordPRLockCleanup(ctx, *intent, scope)
		if err != nil {
			return err
		}
	}
	count, err := applyRecordedPRUnlock(ctx, db, gh, intent, pull, now)
	if err == nil {
		slog.Info("Digger retried closed PR lock cleanup", "repo", intent.Repo, "pr", intent.Number, "released", count)
	}
	return err
}

func deferPRLockCleanup(ctx context.Context, db *models.Database, intent *models.PRLockCleanup, now time.Time, observed error) error {
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := db.DeferPRLockCleanup(storeCtx, intent, now); err != nil {
		return err
	}
	return observed
}
