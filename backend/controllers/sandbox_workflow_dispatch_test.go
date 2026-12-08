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
	org := models.Organisation{Name: models.DEFAULT_ORG_NAME, ExternalId: models.DEFAULT_ORG_NAME, ExternalSource: "test"}
	require.NoError(t, db.GormDB.Create(&org).Error)
	_, err := db.CreateGithubInstallationLink(&org, config.SandboxWorkflowInstallation)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(config.SandboxWorkflowInstallation, config.SandboxWorkflowAppID, "neverendingsupport", 1, config.SandboxWorkflowRepository)
	require.NoError(t, err)
	for _, key := range []string{token, "cli:other-job", "cli:second-job"} {
		require.NoError(t, db.GormDB.Create(&models.JobToken{Value: key, OrganisationID: org.ID, Type: models.CliJobAccessType, Expiry: time.Now().Add(time.Hour)}).Error)
	}
	repo := models.Repo{
		Name: "sandbox", RepoFullName: config.SandboxWorkflowRepository, VCS: models.DiggerVCSGithub,
		OrganisationID: org.ID, GithubAppId: config.SandboxWorkflowAppID,
		GithubAppInstallationId: config.SandboxWorkflowInstallation,
	}
	require.NoError(t, db.GormDB.Create(&repo).Error)
	payload := scheduler.JobJson{
		JobType: "plan", ProjectName: project, ProjectDir: "projects/" + project, Commands: []string{"digger plan"},
		PullRequestNumber: github.Int(pr), Commit: head, Branch: branch, EventName: "issue_comment",
		Namespace: config.SandboxWorkflowRepository, BackendJobToken: token,
	}
	sourceID := 70
	var batch models.DiggerBatch
	insertJob := func(id, key string) {
		batch = models.DiggerBatch{
			ID: uuid.New(), DiggerBatchID: "protected", VCS: models.DiggerVCSGithub, CheckRunId: github.String("101"),
			PrNumber: pr, CommitSha: head, CommentId: github.Int64(77), BranchName: branch,
			GithubInstallationId: config.SandboxWorkflowInstallation, RepoFullName: config.SandboxWorkflowRepository,
			RepoOwner: "neverendingsupport", RepoName: "infra-digger-sandbox", BatchType: scheduler.DiggerCommandPlan,
		}
		require.NoError(t, db.GormDB.Create(&batch).Error)
		require.NoError(t, db.CreateBatchCommandOrigin(batch.ID, models.GitHubCommandSource{
			RepositoryID: config.SandboxWorkflowRepositoryID,
			CommentID:    int64(sourceID), BodySHA256: strings.Repeat("8", 64),
		}, []string{project}))
		batchID := batch.ID.String()
		jobPayload := payload
		jobPayload.BackendJobToken = key
		data, err := json.Marshal(jobPayload)
		require.NoError(t, err)
		summary := models.DiggerJobSummary{}
		require.NoError(t, db.GormDB.Create(&summary).Error)
		job := models.DiggerJob{DiggerJobID: id, BatchID: &batchID, CheckRunId: github.String("102"), ProjectName: project, SerializedJobSpec: data, DiggerJobSummaryID: summary.ID, Status: scheduler.DiggerJobCreated}
		require.NoError(t, db.GormDB.Create(&job).Error)
		require.NoError(t, db.SealBatchCommandOrigin(batch.ID))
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
	t.Setenv("JWT_AUTH", "false")
	t.Setenv("HTTP_BASIC_AUTH", "true")
	t.Setenv("BEARER_AUTH_TOKEN", "local-test-admin")
	t.Setenv("DIGGER_INTERNAL_SECRET", "test-internal-secret")
	router := gin.New()
	router.GET("/api/repos/:repo_id/jobs", middleware.InternalApiAuth(), middleware.HeadersApiAuth(), GetJobsForRepoApi)
	router.GET("/repos/:repo/projects/:projectName/jobs/:jobId/protected-dispatch", middleware.GetApiMiddleware(), middleware.AccessLevel(models.CliJobAccessType), VerifySandboxWorkflowDispatch)
	verifyAt := func(repoPath, projectPath, key string, run, attempt int, workflowCommit, digest string) int {
		path := fmt.Sprintf("/repos/%s/projects/%s/jobs/%s/protected-dispatch?run_id=%d&run_attempt=%d&workflow_commit=%s&spec_sha256=%s",
			repoPath, projectPath, jobID, run, attempt, workflowCommit, digest)
		request := httptest.NewRequest(http.MethodGet, path, nil)
		if key != "" {
			request.Header.Set("Authorization", "Bearer "+key)
		}
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		return response.Code
	}

	const repoPath = "neverendingsupport-infra-digger-sandbox"
	verify := func(key string, run, attempt int, workflowCommit, digest string) int {
		return verifyAt(repoPath, project, key, run, attempt, workflowCommit, digest)
	}

	observe := func(version string, authenticated bool) *httptest.ResponseRecorder {
		query := fmt.Sprintf("/api/repos/%d/jobs?pr_number=%d&source_comment_id=%d", repo.ID, pr, sourceID)
		if version != "" {
			query += "&protected_workflow_version=" + version
		}
		req := httptest.NewRequest(http.MethodGet, query, nil)
		req.Header.Set("DIGGER_ORG_ID", org.ExternalId)
		req.Header.Set("DIGGER_ORG_SOURCE", org.ExternalSource)
		req.Header.Set("DIGGER_USER_ID", "reader")
		if authenticated {
			req.Header.Set("Authorization", "Bearer test-internal-secret")
		}
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		return response
	}
	proof := func(version string) *models.ProtectedWorkflowEvidence {
		response := observe(version, true)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		require.NotContains(t, response.Body.String(), "backend_job_token")
		require.NotContains(t, response.Body.String(), token)
		var evidence struct {
			Provenance models.CommandProvenance `json:"command_provenance"`
		}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &evidence))
		require.True(t, evidence.Provenance.Complete)
		require.Len(t, evidence.Provenance.Batches, 1)
		manifest := evidence.Provenance.Batches[0]
		require.True(t, manifest.ManifestComplete)
		require.Equal(t, head, manifest.Origin.CommitSHA)
		require.Len(t, manifest.Jobs, 1)
		require.Equal(t, jobID, manifest.Jobs[0].JobID)
		require.Equal(t, project, manifest.Jobs[0].Project)
		return manifest.Jobs[0].ProtectedWorkflow
	}

	treeID := strings.Repeat("f", 40)
	var digest, workflowBlob string
	var dispatched, legacyDispatches int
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
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/actions/workflows/digger_workflow.yml/dispatches"):
			legacyDispatches++
			var request github.CreateWorkflowDispatchEventRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
			require.Equal(t, "ordinary-branch", request.Ref)
			return scopeTestResponse(r, 204, nil)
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
	t.Run("a canary cannot dispatch without a review pin", func(t *testing.T) {
		t.Setenv("DIGGER_SANDBOX_PROTECTED_WORKFLOW_BLOB", "")
		job := input
		job.VCS.WorkflowFile = config.SandboxLegacyWorkflowFile
		require.ErrorContains(t, backend.TriggerWorkflow(job, "workflow", ""), "requires a review pin")
		require.Zero(t, dispatched)
		require.Zero(t, legacyDispatches)
	})
	t.Run("keeps ordinary sandbox jobs on the legacy workflow", func(t *testing.T) {
		ordinary := input
		ordinary.Job.ProjectName, ordinary.Job.ProjectDir, ordinary.Job.Branch = "gamma", "projects/gamma", "ordinary-branch"
		ordinary.VCS.WorkflowFile = config.SandboxLegacyWorkflowFile
		require.NoError(t, backend.TriggerWorkflow(ordinary, "workflow", ""))
		require.Equal(t, 1, legacyDispatches)
		for _, reserved := range []string{"protected-sandbox.yml", "protected-sandbox%2Eyml", "1234"} {
			ordinary.VCS.WorkflowFile = reserved
			require.ErrorContains(t, backend.TriggerWorkflow(ordinary, "workflow", ""), "must use the legacy workflow")
		}
		require.Equal(t, 1, legacyDispatches)
		require.Zero(t, dispatched)
	})
	t.Run("a single canary marker cannot fall back to legacy", func(t *testing.T) {
		for _, tt := range []struct{ project, dir, branch string }{
			{"gamma", "projects/gamma", branch},
			{project, "projects/gamma", "ordinary-branch"},
			{"gamma", "projects/" + project, "ordinary-branch"},
		} {
			bad := input
			bad.VCS.WorkflowFile = config.SandboxLegacyWorkflowFile
			bad.Job.ProjectName, bad.Job.ProjectDir, bad.Job.Branch = tt.project, tt.dir, tt.branch
			require.Error(t, backend.TriggerWorkflow(bad, "workflow", ""))
		}
		require.Equal(t, 1, legacyDispatches)
		require.Zero(t, dispatched)
	})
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
		pending := proof("1")
		require.NotNil(t, pending)
		require.Equal(t, "pending", pending.State)
		require.Zero(t, pending.RunID)
		require.Zero(t, pending.RunAttempt)
		require.Equal(t, reviewedBlob, pending.WorkflowBlob)
	})
	t.Run("the recorded run alone can pass", func(t *testing.T) {
		jobID, token = "sandbox456", "cli:second-job"
		sourceID++
		insertJob(jobID, token)
		input.JobId = jobID
		input.Job.BackendJobToken = token
		failAck = false
		require.NoError(t, backend.TriggerWorkflow(input, "workflow", ""))
		require.Equal(t, 2, dispatched)
		require.Equal(t, http.StatusForbidden, observe("1", false).Code)
		require.Equal(t, http.StatusBadRequest, observe("2", true).Code)
		require.Equal(t, http.StatusBadRequest, observe("1&protected_workflow_version=1", true).Code)
		require.NotContains(t, observe("", true).Body.String(), "protected_workflow")
		bound := proof("1")
		require.Equal(t, &models.ProtectedWorkflowEvidence{
			Version: 1, State: "bound", RepositoryID: config.SandboxWorkflowRepositoryID,
			RepoFullName: config.SandboxWorkflowRepository, AppID: config.SandboxWorkflowAppID,
			InstallationID: config.SandboxWorkflowInstallation, WorkflowPath: ".github/workflows/protected-sandbox.yml",
			WorkflowRef: "refs/heads/main", WorkflowCommit: commit, WorkflowBlob: reviewedBlob, SpecSHA256: digest,
			RunID: runID, RunAttempt: 1,
		}, bound)
		require.Equal(t, http.StatusNoContent, verify(token, runID, 1, commit, digest))
		require.Equal(t, http.StatusForbidden, verifyAt("neverendingsupport-infra-terraform", project, token, runID, 1, commit, digest))
		require.Equal(t, http.StatusForbidden, verifyAt(repoPath, "pgqueuer-canary-b", token, runID, 1, commit, digest))
		require.Equal(t, http.StatusForbidden, verifyAt(repoPath, "gamma", token, runID, 1, commit, digest))
		require.Equal(t, http.StatusForbidden, verify("", runID, 1, commit, digest))
		require.Equal(t, http.StatusForbidden, verify("local-test-admin", runID, 1, commit, digest))
		former := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/sandbox/protected-dispatch/"+jobID, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		router.ServeHTTP(former, req)
		require.Equal(t, http.StatusNotFound, former.Code)
		t.Run("retains the original reviewed blob when the pin changes", func(t *testing.T) {
			t.Setenv("DIGGER_SANDBOX_PROTECTED_WORKFLOW_BLOB", strings.Repeat("4", 40))
			require.Equal(t, bound, proof("1"))
			require.Equal(t, http.StatusForbidden, verify(token, runID, 1, commit, digest))
		})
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
		require.NoError(t, db.GormDB.Model(&repo).Update("github_app_id", 1).Error)
		require.Nil(t, proof("1"), "wrong App binding cannot qualify")
		require.NoError(t, db.GormDB.Model(&repo).Update("github_app_id", config.SandboxWorkflowAppID).Error)
		require.NoError(t, db.GormDB.Model(&models.DiggerJob{}).Where("digger_job_id = ?", jobID).
			UpdateColumn("workflow_run_id", runID+1).Error)
		require.Nil(t, proof("1"), "a conflicting callback cannot qualify the bound run")
		require.NoError(t, db.GormDB.Model(&models.BatchCommandOrigin{}).Where("batch_id = ?", batch.ID).UpdateColumn("sealed", false).Error)
		require.NotContains(t, observe("1", true).Body.String(), "protected_workflow", "an unsealed origin cannot qualify")
	})
}
