package ci_backends

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/diggerhq/digger/backend/config"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/diggerhq/digger/libs/spec"
	"github.com/google/go-github/v61/github"
)

func sandboxWorkflowBlob(job spec.Spec) (string, error) {
	if !strings.EqualFold(job.VCS.RepoFullname, config.SandboxWorkflowRepository) &&
		!strings.EqualFold(job.VCS.RepoOwner+"/"+job.VCS.RepoName, config.SandboxWorkflowRepository) {
		return "", nil
	}
	dir := path.Clean(job.Job.ProjectDir)
	project := strings.TrimPrefix(dir, "projects/")
	canary := config.IsSandboxWorkflowProject(job.Job.ProjectName) ||
		(dir != project && config.IsSandboxWorkflowProject(project)) ||
		strings.HasPrefix(job.Job.Branch, config.SandboxWorkflowBranchPrefix)
	if canary {
		blob, err := config.SandboxWorkflowBlob()
		if err == nil && blob == "" {
			err = errors.New("protected sandbox workflow requires a review pin")
		}
		return blob, err
	}

	// Existing sandbox projects use the legacy file. Other names or numeric
	// IDs must not dispatch the dedicated workflow from a PR branch.
	if job.VCS.WorkflowFile != config.SandboxLegacyWorkflowFile {
		return "", errors.New("ordinary sandbox jobs must use the legacy workflow")
	}
	return "", nil
}

func (g GithubActionCi) triggerSandboxWorkflow(ctx context.Context, job spec.Spec, runName, reviewedBlob string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	stored, err := models.DB.GetDiggerJob(job.JobId)
	if err != nil {
		return fmt.Errorf("read protected dispatch job: %w", err)
	}
	if err := validateSandboxDispatch(job, stored); err != nil {
		return err
	}

	install, err := models.DB.GetGithubAppInstallationByIdAndRepo(config.SandboxWorkflowInstallation, config.SandboxWorkflowRepository)
	if err != nil || install == nil || install.GithubAppId != config.SandboxWorkflowAppID {
		return errors.New("protected dispatch installation is unavailable")
	}
	repository, _, err := g.Client.Repositories.Get(ctx, job.VCS.RepoOwner, job.VCS.RepoName)
	if err != nil {
		return fmt.Errorf("read protected dispatch repository: %w", err)
	}
	if repository.GetID() != config.SandboxWorkflowRepositoryID || repository.GetFullName() != config.SandboxWorkflowRepository ||
		repository.GetDefaultBranch() != config.SandboxWorkflowBranch {
		return errors.New("protected dispatch repository binding changed")
	}

	branch, _, err := g.Client.Repositories.GetBranch(ctx, job.VCS.RepoOwner, job.VCS.RepoName, config.SandboxWorkflowBranch, 0)
	if err != nil {
		return fmt.Errorf("read protected dispatch branch: %w", err)
	}
	workflowCommit := branch.GetCommit().GetSHA()
	if !branch.GetProtected() || !config.IsSandboxWorkflowGitObject(workflowCommit) {
		return errors.New("protected dispatch requires protected main")
	}
	if err := verifySandboxWorkflowBlob(ctx, g.Client, job.VCS.RepoOwner, job.VCS.RepoName, workflowCommit, reviewedBlob); err != nil {
		return err
	}

	job.VCS.WorkflowFile = config.SandboxWorkflowFile
	body, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("serialize protected dispatch job: %w", err)
	}
	digest := sha256.Sum256(body)
	if err := models.DB.PrepareSandboxWorkflowDispatch(ctx, stored.ID, workflowCommit, reviewedBlob, hex.EncodeToString(digest[:])); err != nil {
		return err
	}

	// This API version returns the exact run ID in the dispatch response. Without
	// that receipt a workflow cannot qualify, even if GitHub started one.
	path := fmt.Sprintf("repos/%s/actions/workflows/%s/dispatches", config.SandboxWorkflowRepository, config.SandboxWorkflowFile)
	request, err := g.Client.NewRequest(http.MethodPost, path, github.CreateWorkflowDispatchEventRequest{
		Ref: config.SandboxWorkflowBranch,
		Inputs: map[string]any{
			"spec": string(body), "run_name": runName,
		},
	})
	if err != nil {
		return err
	}
	request.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	var receipt struct {
		RunID int64 `json:"workflow_run_id"`
	}
	response, err := g.Client.Do(ctx, request, &receipt)
	if err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK || receipt.RunID <= 0 {
		return errors.New("GitHub did not return a protected workflow run ID")
	}
	if err := models.DB.BindSandboxWorkflowRun(ctx, stored.ID, receipt.RunID); err != nil {
		return err
	}
	slog.Info("Sandbox workflow dispatch bound", "jobId", job.JobId, "jobCommit", job.Job.Commit,
		"workflowCommit", workflowCommit, "workflowRunId", receipt.RunID, "workflowRunAttempt", 1)
	return nil
}

func verifySandboxWorkflowBlob(ctx context.Context, client *github.Client, owner, repo, commit, reviewedBlob string) error {
	gitCommit, _, err := client.Git.GetCommit(ctx, owner, repo, commit)
	if err != nil {
		return fmt.Errorf("read protected workflow commit: %w", err)
	}
	treeSHA := gitCommit.GetTree().GetSHA()
	if gitCommit.GetSHA() != commit || !config.IsSandboxWorkflowGitObject(treeSHA) {
		return errors.New("protected workflow commit identity changed")
	}
	tree, _, err := client.Git.GetTree(ctx, owner, repo, treeSHA, true)
	if err != nil {
		return fmt.Errorf("read protected workflow tree: %w", err)
	}
	if tree.GetTruncated() || tree.GetSHA() != treeSHA {
		return errors.New("protected workflow tree identity changed")
	}
	for _, entry := range tree.Entries {
		if entry.GetPath() == ".github/workflows/"+config.SandboxWorkflowFile &&
			entry.GetType() == "blob" && entry.GetMode() == "100644" && entry.GetSHA() == reviewedBlob {
			return nil
		}
	}
	return errors.New("protected workflow blob differs from the review pin")
}

func validateSandboxDispatch(job spec.Spec, stored *models.DiggerJob) error {
	batch := stored.Batch
	if batch == nil || stored.WorkflowDispatchStartedAt == nil || stored.DependencyRetiredAt != nil ||
		batch.GithubInstallationId != config.SandboxWorkflowInstallation || batch.RepoFullName != config.SandboxWorkflowRepository ||
		batch.VCS != models.DiggerVCSGithub || job.VCS.RepoFullname != config.SandboxWorkflowRepository ||
		job.VCS.RepoOwner+"/"+job.VCS.RepoName != config.SandboxWorkflowRepository || job.Job.Namespace != config.SandboxWorkflowRepository ||
		job.Job.PullRequestNumber == nil || *job.Job.PullRequestNumber <= 0 || *job.Job.PullRequestNumber != batch.PrNumber ||
		job.Job.Commit != batch.CommitSha || !config.IsSandboxWorkflowGitObject(job.Job.Commit) ||
		job.Job.EventName != "issue_comment" || job.Job.Branch != batch.BranchName || !strings.HasPrefix(job.Job.Branch, config.SandboxWorkflowBranchPrefix) ||
		batch.CommentId == nil || *batch.CommentId <= 0 || job.CommentId != strconv.FormatInt(*batch.CommentId, 10) {
		return errors.New("protected dispatch job identity does not match the sandbox fixture")
	}
	project := job.Job.ProjectName
	if !config.IsSandboxWorkflowProject(project) ||
		stored.ProjectName != project || job.Job.ProjectDir != "projects/"+project ||
		!slices.Equal(job.Job.Commands, []string{"digger " + string(batch.BatchType)}) ||
		(batch.BatchType != scheduler.DiggerCommandPlan && batch.BatchType != scheduler.DiggerCommandApply) {
		return errors.New("protected dispatch requires a sandbox fixture plan or apply")
	}
	return nil
}
