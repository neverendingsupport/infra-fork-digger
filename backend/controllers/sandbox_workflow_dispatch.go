package controllers

import (
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/diggerhq/digger/backend/config"
	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/gin-gonic/gin"
)

var sandboxDispatchJobID = regexp.MustCompile(`^[a-zA-Z0-9]{10}$`)

// VerifySandboxWorkflowDispatch compares the runner input with the exact job
// and workflow run admitted by the protected dispatcher. The caller still
// verifies the GitHub workflow identity and live PR tree before using credentials.
func VerifySandboxWorkflowDispatch(c *gin.Context) {
	blob, err := config.SandboxWorkflowBlob()
	if err != nil || blob == "" {
		c.Status(http.StatusNotFound)
		return
	}
	repo, project := c.Param("repo"), c.Param("projectName")
	if repo != strings.ReplaceAll(config.SandboxWorkflowRepository, "/", "-") ||
		!config.IsSandboxWorkflowProject(project) {
		c.Status(http.StatusForbidden)
		return
	}
	run, err := strconv.ParseInt(c.Query("run_id"), 10, 64)
	commit, digest := c.Query("workflow_commit"), c.Query("spec_sha256")
	jobID := c.Param("jobId")
	decodedDigest, digestErr := hex.DecodeString(digest)
	if err != nil || run <= 0 || c.Query("run_attempt") != "1" || !config.IsSandboxWorkflowGitObject(commit) ||
		digestErr != nil || len(decodedDigest) != 32 || !sandboxDispatchJobID.MatchString(jobID) {
		c.Status(http.StatusBadRequest)
		return
	}
	job, err := models.DB.GetDiggerJob(jobID)
	if err != nil {
		c.Status(http.StatusServiceUnavailable)
		return
	}
	batch := job.Batch
	if job.ProjectName != project || batch == nil || batch.RepoFullName != config.SandboxWorkflowRepository ||
		batch.GithubInstallationId != config.SandboxWorkflowInstallation ||
		job.WorkflowDispatchStartedAt == nil || job.DependencyRetiredAt != nil ||
		job.ProtectedWorkflowCommit == "" || job.ProtectedWorkflowCommit != commit || job.ProtectedWorkflowBlob != blob ||
		subtle.ConstantTimeCompare([]byte(job.ProtectedWorkflowSpecDigest), []byte(digest)) != 1 ||
		!jobTokenMatchesJob(c.GetString(middleware.JOB_TOKEN_KEY), job) {
		c.Status(http.StatusForbidden)
		return
	}
	link, err := models.DB.GetGithubAppInstallationLink(batch.GithubInstallationId)
	if err != nil {
		c.Status(http.StatusServiceUnavailable)
		return
	}
	install, err := models.DB.GetGithubAppInstallationByIdAndRepo(batch.GithubInstallationId, batch.RepoFullName)
	if err != nil {
		c.Status(http.StatusServiceUnavailable)
		return
	}
	if install == nil || install.GithubAppId != config.SandboxWorkflowAppID ||
		link == nil || link.OrganisationId != c.GetUint(middleware.ORGANISATION_ID_KEY) {
		c.Status(http.StatusForbidden)
		return
	}
	if job.ProtectedWorkflowRunID == 0 {
		c.Status(http.StatusConflict)
		return
	}
	if job.ProtectedWorkflowRunID != run {
		c.Status(http.StatusForbidden)
		return
	}
	c.Status(http.StatusNoContent)
}
