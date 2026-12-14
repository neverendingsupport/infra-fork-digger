package controllers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"

	backendlocking "github.com/diggerhq/digger/backend/locking"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/ci"
	githubci "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/google/go-github/v61/github"
)

var deletedBranchUnlock = regexp.MustCompile(`(?i)^\s*digger[ \t]+unlock(?:[ \t]+-p[ \t]+([a-z0-9_.-]+))?\s*$`)
var prWorkCommit = regexp.MustCompile(`^[a-f0-9]{40}$`)

func acquirePRWork(ctx context.Context, orgID uint, repo string, number int) (*models.Database, func(), error) {
	waitCtx, cancel := context.WithTimeout(ctx, backendlocking.RepositoryLockTimeout)
	defer cancel()
	releaseDB, release, err := models.DB.AcquirePRWorkFence(waitCtx, orgID, repo, number)
	if err != nil {
		slog.Warn("Could not acquire PR work fence", "repo", repo, "pr", number, "error", err)
	}
	if err != nil {
		return nil, nil, err
	}
	return releaseDB, sync.OnceFunc(release), nil
}

func readPRWorkState(ctx context.Context, gh *githubci.GithubService, repo string, repoID int64, number int) (*github.PullRequest, error) {
	readCtx, cancel := context.WithTimeout(ctx, backendlocking.RepositoryLockTimeout)
	defer cancel()
	pull, _, err := gh.Client.PullRequests.Get(readCtx, gh.Owner, gh.RepoName, number)
	if err != nil {
		return nil, err
	}
	base := pull.GetBase().GetRepo()
	if pull.GetNumber() != number || base.GetID() != repoID || repoID <= 0 ||
		!strings.EqualFold(base.GetFullName(), repo) || !prWorkCommit.MatchString(pull.GetHead().GetSHA()) ||
		(pull.GetState() != "open" && pull.GetState() != "closed") {
		return nil, errors.New("could not verify repository and PR state")
	}
	return pull, nil
}

func samePRClosure(observed, current *github.PullRequest) bool {
	return observed.GetState() == "closed" && current.GetState() == "closed" &&
		!observed.GetClosedAt().IsZero() && observed.GetClosedAt().Equal(current.GetClosedAt()) &&
		observed.GetHead().GetSHA() == current.GetHead().GetSHA() &&
		observed.GetMerged() == current.GetMerged() &&
		(!current.GetMerged() || (prWorkCommit.MatchString(current.GetMergeCommitSHA()) &&
			observed.GetMergeCommitSHA() == current.GetMergeCommitSHA()))
}

func prHeadBranchDeleted(ctx context.Context, gh *githubci.GithubService, pull *github.PullRequest) (bool, error) {
	head, err := readPRHeadBranch(ctx, gh, pull)
	return head == "" && err == nil, err
}

func readPRHeadBranch(ctx context.Context, gh *githubci.GithubService, pull *github.PullRequest) (string, error) {
	head := pull.GetHead()
	repo := head.GetRepo()
	if repo.GetID() <= 0 || repo.GetOwner().GetLogin() == "" || repo.GetName() == "" || head.GetRef() == "" {
		return "", errors.New("could not verify the PR head repository")
	}
	branch, response, err := gh.Client.Repositories.GetBranch(ctx, repo.GetOwner().GetLogin(), repo.GetName(), head.GetRef(), 0)
	if response != nil && response.StatusCode == 404 {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	sha := branch.GetCommit().GetSHA()
	if branch.GetName() != head.GetRef() || !prWorkCommit.MatchString(sha) {
		return "", errors.New("could not verify the PR head branch")
	}
	return sha, nil
}

func readDeletedBranchPolicy(ctx context.Context, gh *githubci.GithubService, pull *github.PullRequest) (*digger_config.DiggerConfig, error) {
	return readPRUnlockPolicy(ctx, gh, pull.GetHead().GetSHA())
}

func readPRUnlockPolicy(ctx context.Context, gh *githubci.GithubService, commit string) (*digger_config.DiggerConfig, error) {
	var definition string
	for _, name := range []string{"digger.yml", "digger.yaml"} {
		file, _, response, err := gh.Client.Repositories.GetContents(ctx, gh.Owner, gh.RepoName, name,
			&github.RepositoryContentGetOptions{Ref: commit})
		if response != nil && response.StatusCode == 404 {
			continue
		}
		if err != nil || definition != "" || file.GetType() != "file" {
			return nil, errors.New("could not determine the PR's Digger policy")
		}
		definition, err = file.GetContent()
		if err != nil || definition == "" {
			return nil, errors.New("could not read the PR's Digger policy")
		}
	}
	if definition == "" {
		return nil, errors.New("the PR's Digger policy is unavailable")
	}
	policy, err := digger_config.LoadDiggerConfigYamlFromString(definition)
	if err != nil {
		return nil, err
	}
	// Checkout-free release evaluates the workflow policy only. Projects
	// generated from the tree are unnecessary and may refer to deleted paths.
	config, _, err := digger_config.ConvertDiggerYamlToConfig(&digger_config.DiggerConfigYaml{
		PrLocks: policy.PrLocks, TrustedAppIDs: policy.TrustedAppIDs, Workflows: policy.Workflows,
	})
	return config, err
}

// The immutable policy must unambiguously authorize an unlock-only close. A
// mixed workflow is left to its ordinary intact-branch behavior.
func permitsDeletedBranchClose(config *digger_config.DiggerConfig, merged bool) bool {
	if !config.PrLocks || len(config.Workflows) == 0 {
		return false
	}
	for _, workflow := range config.Workflows {
		if workflow.Configuration == nil {
			return false
		}
		commands := workflow.Configuration.OnPullRequestClosed
		if merged {
			commands = workflow.Configuration.OnCommitToDefault
		}
		if len(commands) != 1 || !strings.EqualFold(strings.TrimSpace(commands[0]), "digger unlock") {
			return false
		}
	}
	return true
}

func releaseDeletedBranchClose(ctx context.Context, db *models.Database, gh *githubci.GithubService, scope models.PRUnlockScope, repoID int64, live *github.PullRequest, defaultBranch string, lifecycleOnly bool, reporter *utils.CommentReporterManager) error {
	if !lifecycleOnly {
		policy, err := readDeletedBranchPolicy(ctx, gh, live)
		if err != nil {
			return reportPRUnlock(reporter, 0, err)
		}
		if !permitsDeletedBranchClose(policy, live.GetMerged() && live.GetBase().GetRef() == defaultBranch) {
			slog.Info("Deleted-branch close did not authorize project unlock", "repo", scope.Repo, "pr", scope.Number)
			return nil
		}
	}
	count, err := finishOrRetryPRUnlock(ctx, db, gh, scope, repoID, live, 0)
	return reportPRUnlock(reporter, count, err)
}

func authorizePRUnlock(ctx context.Context, gh *githubci.GithubService, event *github.IssueCommentEvent, pull *github.PullRequest, config *digger_config.DiggerConfig) error {
	sender := event.GetSender()
	if sender.GetID() <= 0 || sender.GetLogin() == "" {
		return errors.New("unlock is not authorized")
	}
	if sender.GetType() == "Bot" {
		userID := event.GetComment().GetUser().GetID()
		if userID == 0 {
			userID = sender.GetID()
		}
		if slices.Contains(config.TrustedAppIDs, userID) ||
			slices.ContainsFunc(pull.Labels, func(label *github.Label) bool { return label.GetName() == "digger:allowbot" }) {
			return nil
		}
		return errors.New("unlock is not authorized for this app")
	}
	permission, _, err := gh.Client.Repositories.GetPermissionLevel(ctx, gh.Owner, gh.RepoName, sender.GetLogin())
	if err != nil || !slices.Contains([]string{"admin", "maintain", "write"}, permission.GetPermission()) {
		return errors.New("unlock requires repository write access")
	}
	return nil
}

func releaseStoppedPRLocks(ctx context.Context, db *models.Database, gh *githubci.GithubService, scope models.PRUnlockScope, repoID int64, pull *github.PullRequest) (int64, error) {
	proofCtx, cancel := context.WithTimeout(ctx, backendlocking.RepositoryLockTimeout)
	defer cancel()
	snapshot, err := db.ReadPRUnlock(proofCtx, scope)
	if err != nil || len(snapshot.Locks) == 0 {
		return 0, err
	}
	seen := make(map[int64]models.PRUnlockRun, len(snapshot.Runs))
	for _, job := range snapshot.Runs {
		if prior, exists := seen[job.WorkflowRunID]; exists {
			if prior.BatchID != job.BatchID || prior.HeadBranch != job.HeadBranch || prior.WorkflowAttempt != job.WorkflowAttempt || prior.WorkflowPath != job.WorkflowPath {
				return 0, models.ErrPRUnlockWorkUnverified
			}
			continue
		}
		run, err := readPRUnlockWorkflowRun(proofCtx, gh, job.WorkflowRunID)
		if err != nil || run.GetID() != job.WorkflowRunID || int64(run.GetRunAttempt()) != job.WorkflowAttempt ||
			run.GetRepository().GetID() != repoID || !strings.EqualFold(run.GetRepository().GetFullName(), scope.Repo) ||
			run.GetHeadBranch() != job.HeadBranch || run.Path != job.WorkflowPath || run.GetEvent() != "workflow_dispatch" ||
			run.GetStatus() != "completed" || run.GetConclusion() == "" {
			return 0, fmt.Errorf("%w: workflow %d", models.ErrPRUnlockWorkUnverified, job.WorkflowRunID)
		}
		seen[job.WorkflowRunID] = job
	}
	current, err := readPRWorkState(proofCtx, gh, scope.Repo, repoID, scope.Number)
	if err != nil || (pull.GetState() == "closed" && !samePRClosure(pull, current)) ||
		(pull.GetState() == "open" && (current.GetState() != "open" || pull.GetHead().GetSHA() != current.GetHead().GetSHA() || (pull.GetDraft() && !current.GetDraft()))) {
		return 0, models.ErrPRUnlockChanged
	}
	return db.CommitPRUnlock(proofCtx, backendlocking.RepositoryLockTimeout, scope, snapshot)
}

type prUnlockWorkflowRun struct {
	github.WorkflowRun
	Path string `json:"path"`
}

// The pinned go-github WorkflowRun type does not expose the path. Read the
// same bounded endpoint with the native client and include that field.
func readPRUnlockWorkflowRun(ctx context.Context, gh *githubci.GithubService, runID int64) (*prUnlockWorkflowRun, error) {
	target := fmt.Sprintf("repos/%s/%s/actions/runs/%d", url.PathEscape(gh.Owner), url.PathEscape(gh.RepoName), runID)
	request, err := gh.Client.NewRequest("GET", target, nil)
	if err != nil {
		return nil, err
	}
	var run prUnlockWorkflowRun
	_, err = gh.Client.Do(ctx, request, &run)
	return &run, err
}

func reportPRUnlock(manager *utils.CommentReporterManager, count int64, err error) error {
	if errors.Is(err, errPRUnlockAlreadyDone) {
		return nil
	}
	if err != nil {
		slog.Info("Digger PR lock cleanup refused", "error", err)
		manager.UpdateComment(":x: Digger kept this PR's project locks because safe cleanup could not be verified. Retry `digger unlock` after its provider jobs have stopped.")
		return err
	}
	manager.UpdateComment(fmt.Sprintf(":white_check_mark: `digger unlock` released %d project lock(s) owned by this PR.", count))
	return nil
}

// githubExplicitLockRelease keeps another PR's lock until the GitHub backend
// verifies stopped work through its own close or authorized unlock. Other CI
// services retain their existing locking behavior.
type githubExplicitLockRelease struct{ ci.PullRequestService }

func (githubExplicitLockRelease) IsClosed(int) (bool, error) { return false, nil }
