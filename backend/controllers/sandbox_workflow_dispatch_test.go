package controllers

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/diggerhq/digger/backend/ci_backends"
	"github.com/diggerhq/digger/backend/config"
	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/diggerhq/digger/libs/spec"
	"github.com/gin-gonic/gin"
	"github.com/google/go-github/v61/github"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestSandboxProtectedWorkflowDispatch(t *testing.T) {
	db := CommandPostgresDB(t)
	previous := models.DB
	models.DB = db
	t.Cleanup(func() { models.DB = previous })
	jobID := "sandbox123"
	const project = "pgqueuer-canary-a"
	const pr = 55
	const runID = 253
	const branch = "test/pgqueuer-canary/overlap"
	token := "cli:job-bound"
	commit, reviewedBlob, head := strings.Repeat("1", 40), strings.Repeat("2", 40), strings.Repeat("3", 40)
	t.Setenv("DIGGER_SANDBOX_PROTECTED_WORKFLOW_BLOB", reviewedBlob)
	org := models.Organisation{Name: "sandbox-dispatch", ExternalId: "sandbox-dispatch", ExternalSource: "test"}
	require.NoError(t, db.GormDB.Create(&org).Error)
	_, err := db.CreateGithubInstallationLink(&org, config.SandboxWorkflowInstallation)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(config.SandboxWorkflowInstallation, config.SandboxWorkflowAppID, "neverendingsupport", 1, config.SandboxWorkflowRepository)
	require.NoError(t, err)
	for _, key := range []string{token, "cli:other-job", "cli:second-job"} {
		require.NoError(t, db.GormDB.Create(&models.JobToken{Value: key, OrganisationID: org.ID, Type: models.CliJobAccessType, Expiry: time.Now().Add(time.Hour)}).Error)
	}
	batch := models.DiggerBatch{
		ID: uuid.New(), DiggerBatchID: "protected", VCS: models.DiggerVCSGithub,
		PrNumber: pr, CommitSha: head, CommentId: github.Int64(77), BranchName: branch,
		GithubInstallationId: config.SandboxWorkflowInstallation, RepoFullName: config.SandboxWorkflowRepository,
		RepoOwner: "neverendingsupport", RepoName: "infra-digger-sandbox", BatchType: scheduler.DiggerCommandPlan,
	}
	require.NoError(t, db.GormDB.Create(&batch).Error)
	payload := scheduler.JobJson{
		ProjectName: project, ProjectDir: "projects/" + project, Commands: []string{"digger plan"},
		PullRequestNumber: github.Int(pr), Commit: head, Branch: branch, EventName: "issue_comment",
		Namespace: config.SandboxWorkflowRepository, BackendJobToken: token,
	}
	batchID := batch.ID.String()
	insertJob := func(id, key string) {
		copy := payload
		copy.BackendJobToken = key
		data, err := json.Marshal(copy)
		require.NoError(t, err)
		summary := models.DiggerJobSummary{}
		require.NoError(t, db.GormDB.Create(&summary).Error)
		job := models.DiggerJob{DiggerJobID: id, BatchID: &batchID, ProjectName: project, SerializedJobSpec: data, DiggerJobSummaryID: summary.ID, Status: scheduler.DiggerJobCreated}
		require.NoError(t, db.GormDB.Create(&job).Error)
		claimed, err := db.ClaimDiggerJobDispatch(&job)
		require.NoError(t, err)
		require.True(t, claimed)
	}
	insertJob(jobID, token)
	input := spec.Spec{
		JobId: jobID, CommentId: "77", Job: payload, VCS: spec.VcsSpec{
			RepoFullname: config.SandboxWorkflowRepository, RepoOwner: batch.RepoOwner, RepoName: batch.RepoName,
			WorkflowFile: "other-workflow.yml",
		},
	}
	t.Setenv("JWT_AUTH", "true")
	router := gin.New()
	router.GET("/sandbox/protected-dispatch/:jobId", middleware.GetApiMiddleware(), middleware.AccessLevel(models.CliJobAccessType), VerifySandboxWorkflowDispatch)
	verify := func(key string, run, attempt int, workflowCommit, digest string) int {
		path := fmt.Sprintf("/sandbox/protected-dispatch/%s?run_id=%d&run_attempt=%d&workflow_commit=%s&spec_sha256=%s", jobID, run, attempt, workflowCommit, digest)
		request := httptest.NewRequest(http.MethodGet, path, nil)
		request.Header.Set("Authorization", "Bearer "+key)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		return response.Code
	}

	treeID := strings.Repeat("f", 40)
	var digest, workflowBlob string
	var dispatched int
	workflowBlob = reviewedBlob
	failAck := true
	transport := commandOriginTransport(func(r *http.Request) (*http.Response, error) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/"+config.SandboxWorkflowRepository:
			return scopeTestResponse(r, 200, github.Repository{
				FullName:      github.String(config.SandboxWorkflowRepository),
				ID:            github.Int64(config.SandboxWorkflowRepositoryID),
				DefaultBranch: github.String("main"),
			})
		case strings.HasSuffix(r.URL.Path, "/branches/main"):
			return scopeTestResponse(r, 200, github.Branch{Protected: github.Bool(true), Commit: &github.RepositoryCommit{SHA: &commit}})
		case strings.HasSuffix(r.URL.Path, "/git/commits/"+commit):
			return scopeTestResponse(r, 200, github.Commit{SHA: &commit, Tree: &github.Tree{SHA: &treeID}})
		case strings.HasSuffix(r.URL.Path, "/git/trees/"+treeID):
			require.Equal(t, "1", r.URL.Query().Get("recursive"))
			return scopeTestResponse(r, 200, github.Tree{SHA: &treeID, Truncated: github.Bool(false), Entries: []*github.TreeEntry{
				{Path: github.String(".github/workflows/protected-sandbox.yml"), Type: github.String("blob"), Mode: github.String("100644"), SHA: &workflowBlob},
			}})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/actions/workflows/protected-sandbox.yml/dispatches"):
			dispatched++
			require.Equal(t, "2026-03-10", r.Header.Get("X-GitHub-Api-Version"))
			var request github.CreateWorkflowDispatchEventRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
			require.Equal(t, "main", request.Ref)
			raw := request.Inputs["spec"].(string)
			var received spec.Spec
			require.NoError(t, json.Unmarshal([]byte(raw), &received))
			require.Equal(t, branch, received.Job.Branch)
			require.Equal(t, head, received.Job.Commit)
			require.Equal(t, "protected-sandbox.yml", received.VCS.WorkflowFile)
			digest = fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
			require.Equal(t, http.StatusConflict, verify(token, runID, 1, commit, digest))
			if failAck {
				return nil, fmt.Errorf("connection closed after possible dispatch")
			}
			return scopeTestResponse(r, 200, map[string]any{"workflow_run_id": runID})
		default:
			return nil, fmt.Errorf("unexpected GitHub request: %s", r.URL.Path)
		}
	})
	backend := ci_backends.GithubActionCi{Client: github.NewClient(&http.Client{Transport: transport})}
	t.Run("rejects changed workflow before sending", func(t *testing.T) {
		workflowBlob = strings.Repeat("4", 40)
		require.ErrorContains(t, backend.TriggerWorkflow(input, "workflow", ""), "differs from the review pin")
		require.Zero(t, dispatched)
		workflowBlob = reviewedBlob
	})
	t.Run("rejects foreign installation and unrelated project", func(t *testing.T) {
		require.NoError(t, db.GormDB.Model(&batch).Update("github_installation_id", 1).Error)
		require.ErrorContains(t, backend.TriggerWorkflow(input, "workflow", ""), "does not match the sandbox fixture")
		require.NoError(t, db.GormDB.Model(&batch).Update("github_installation_id", config.SandboxWorkflowInstallation).Error)
		other := input
		other.Job.ProjectName = "gamma"
		require.ErrorContains(t, backend.TriggerWorkflow(other, "workflow", ""), "requires a sandbox fixture")
		require.Zero(t, dispatched)
	})
	t.Run("a lost response does not admit the run or allow a second send", func(t *testing.T) {
		require.ErrorContains(t, backend.TriggerWorkflow(input, "workflow", ""), "connection closed")
		require.Equal(t, http.StatusConflict, verify(token, runID, 1, commit, digest))
		require.Error(t, backend.TriggerWorkflow(input, "workflow", ""))
		require.Equal(t, 1, dispatched)
	})
	t.Run("the recorded run alone can pass", func(t *testing.T) {
		jobID, token = "sandbox456", "cli:second-job"
		insertJob(jobID, token)
		input.JobId = jobID
		input.Job.BackendJobToken = token
		failAck = false
		require.NoError(t, backend.TriggerWorkflow(input, "workflow", ""))
		require.Equal(t, 2, dispatched)
		require.Equal(t, http.StatusNoContent, verify(token, runID, 1, commit, digest))
		require.Equal(t, http.StatusForbidden, verify(token, runID+1, 1, commit, digest))
		require.Equal(t, http.StatusBadRequest, verify(token, runID, 2, commit, digest))
		require.Equal(t, http.StatusForbidden, verify(token, runID, 1, head, digest))
		require.Equal(t, http.StatusForbidden, verify(token, runID, 1, commit, strings.Repeat("f", 64)))
		require.Equal(t, http.StatusForbidden, verify("cli:other-job", runID, 1, commit, digest))
		updated, err := db.GetDiggerJob(jobID)
		require.NoError(t, err)
		require.Error(t, recordWorkflowAttempt(updated, SetJobStatusRequest{WorkflowRunID: runID + 1, WorkflowRunAttempt: 1}))
		require.Error(t, recordWorkflowAttempt(updated, SetJobStatusRequest{WorkflowRunID: runID, WorkflowRunAttempt: 2}))
		require.NoError(t, recordWorkflowAttempt(updated, SetJobStatusRequest{
			WorkflowRunID: runID, WorkflowRunAttempt: 1,
			WorkflowUrl: fmt.Sprintf("https://github.com/%s/actions/runs/%d", config.SandboxWorkflowRepository, runID),
		}))
	})
}
