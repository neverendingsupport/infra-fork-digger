package models

import (
	"regexp"

	"github.com/diggerhq/digger/backend/config"
	"gorm.io/gorm"
)

var protectedSpecDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)

// ProtectedWorkflowEvidence binds one sealed job to the workflow dispatched for
// it. The analysis of current GitHub state and job outcome belongs to the reader.
type ProtectedWorkflowEvidence struct {
	Version        int    `json:"version"`
	State          string `json:"state"`
	RepositoryID   int64  `json:"repository_id"`
	RepoFullName   string `json:"repo_full_name"`
	AppID          int64  `json:"app_id"`
	InstallationID int64  `json:"installation_id"`
	WorkflowPath   string `json:"workflow_path"`
	WorkflowRef    string `json:"workflow_ref"`
	WorkflowCommit string `json:"workflow_commit"`
	WorkflowBlob   string `json:"workflow_blob"`
	SpecSHA256     string `json:"spec_sha256"`
	RunID          int64  `json:"run_id"`
	RunAttempt     int64  `json:"run_attempt"`
}

func hasProtectedWorkflowRepository(tx *gorm.DB, repo *Repo) (bool, error) {
	if repo == nil || repo.RepoFullName != config.SandboxWorkflowRepository {
		return false, nil
	}
	var id uint
	result := tx.Raw(`SELECT r.id`+activeCommandRepo+`
		AND r.id = ? AND r.organisation_id = ? AND r.repo_full_name = ?
		AND r.github_app_id = ? AND r.github_app_installation_id = ?
		AND NOT EXISTS (SELECT 1 FROM github_app_installation_links link
			WHERE link.github_installation_id = r.github_app_installation_id
			AND link.organisation_id IS DISTINCT FROM r.organisation_id
			AND link.status = ? AND link.deleted_at IS NULL)`,
		GithubAppInstallActive, GithubAppInstallationLinkActive, repo.ID, repo.OrganisationID, config.SandboxWorkflowRepository,
		config.SandboxWorkflowAppID, config.SandboxWorkflowInstallation, GithubAppInstallationLinkActive).Scan(&id)
	return result.RowsAffected == 1 && id == repo.ID, result.Error
}

func protectedWorkflowEvidence(origin BatchCommandOrigin, entry BatchCommandOriginJob, job DiggerJob) *ProtectedWorkflowEvidence {
	if origin.RepositoryID != config.SandboxWorkflowRepositoryID || origin.GithubInstallationID != config.SandboxWorkflowInstallation ||
		!config.IsSandboxWorkflowProject(entry.Project) ||
		job.WorkflowDispatchStartedAt == nil || job.DependencyRetiredAt != nil ||
		!config.IsSandboxWorkflowGitObject(job.ProtectedWorkflowCommit) ||
		!config.IsSandboxWorkflowGitObject(job.ProtectedWorkflowBlob) ||
		!protectedSpecDigest.MatchString(job.ProtectedWorkflowSpecDigest) {
		return nil
	}
	proof := &ProtectedWorkflowEvidence{
		Version: 1, State: "pending", RepositoryID: origin.RepositoryID, RepoFullName: origin.RepoFullName,
		AppID: config.SandboxWorkflowAppID, InstallationID: origin.GithubInstallationID,
		WorkflowPath:   ".github/workflows/" + config.SandboxWorkflowFile,
		WorkflowRef:    "refs/heads/" + config.SandboxWorkflowBranch,
		WorkflowCommit: job.ProtectedWorkflowCommit, WorkflowBlob: job.ProtectedWorkflowBlob,
		SpecSHA256: job.ProtectedWorkflowSpecDigest,
	}
	if job.ProtectedWorkflowRunID > 0 {
		if (job.WorkflowRunID != 0 || job.WorkflowRunAttempt != 0) &&
			(job.WorkflowRunID != job.ProtectedWorkflowRunID || job.WorkflowRunAttempt != 1) {
			return nil
		}
		proof.State, proof.RunID, proof.RunAttempt = "bound", job.ProtectedWorkflowRunID, 1
	}
	return proof
}
