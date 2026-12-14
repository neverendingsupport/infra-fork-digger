package controllers

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/diggerhq/digger/backend/ci_backends"
	"github.com/diggerhq/digger/backend/config"
	backendlocking "github.com/diggerhq/digger/backend/locking"
	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/ci"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/locking"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/gin-gonic/gin"
	"github.com/google/go-github/v61/github"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

const unlockFixtureSecret = "pr-unlock-fixture"
const unlockFixtureRepo = "owner/repo"
const unlockFixtureBranch = "gone"
const unlockFixtureInstall = 23
const unlockFixturePR = 2

func TestOwnedPRUnlockPostgres(t *testing.T) {
	for _, name := range []string{
		"merged_close", "unmerged_close", "manual", "selected_project",
		"live_work", "queued_child", "unreadable_work", "active_rerun",
		"other_owner_replaces_lock", "unauthorized_manual", "shared_token",
		"delayed_plan_recreated_branch", "delayed_check_action", "delayed_close_reopened", "opt_out", "comment_only", "merged_nondefault", "retired_child",
		"other_branch_run", "protected_sandbox_run", "protected_lost_receipt",
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newPRUnlockFixture(t)
			event := "pull_request"
			command := "digger unlock"
			switch name {
			case "unmerged_close":
				fixture.pull.Merged = github.Bool(false)
				fixture.pull.MergeCommitSHA = nil
			case "manual":
				event = "issue_comment"
			case "selected_project":
				event = "issue_comment"
				command = "digger unlock -p alpha"
			case "live_work":
				fixture.setStatus(t, scheduler.DiggerJobStarted)
			case "queued_child":
				fixture.setStatus(t, scheduler.DiggerJobQueuedForRun)
			case "unreadable_work":
				fixture.runError = true
			case "active_rerun":
				fixture.runStatus = "in_progress"
				fixture.runAttempt = 2
			case "other_owner_replaces_lock":
				fixture.onRun = func() {
					require.NoError(t, fixture.db.GormDB.Model(&models.DiggerLock{}).
						Where("id = ?", fixture.owned[0]).Update("lock_id", 4).Error)
				}
			case "unauthorized_manual":
				event = "issue_comment"
				fixture.permission = "read"
			case "shared_token":
				clone := fixture.job
				clone.ID = 0
				clone.DiggerJobID = uuid.NewString()
				require.NoError(t, fixture.db.GormDB.Create(&clone).Error)
			case "delayed_plan_recreated_branch":
				event = "issue_comment"
				command = "digger plan"
				fixture.hasBranch = true
			case "delayed_check_action":
				event = "check_run"
				fixture.hasBranch = true
			case "delayed_close_reopened":
				fixture.currentOverride = func(p github.PullRequest) github.PullRequest {
					p.State = github.String("open")
					p.Merged = github.Bool(false)
					return p
				}
			case "opt_out":
				fixture.config += "workflows:\n  default:\n    workflow_configuration:\n      on_commit_to_default: [digger apply]\n"
			case "comment_only":
				t.Setenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS", "1")
			case "merged_nondefault":
				fixture.pull.Base.Ref = github.String("release")
				fixture.config += "workflows:\n  default:\n    workflow_configuration:\n      on_commit_to_default: [digger apply]\n"
			case "other_branch_run":
				fixture.runBranch = "elsewhere"
			case "protected_sandbox_run":
				fixture.bindProtectedRun(t, fixture.job.WorkflowRunID)
			case "protected_lost_receipt":
				fixture.bindProtectedRun(t, 0)
			case "retired_child":
				t.Setenv("DIGGER_DEPENDENCY_RETIREMENT_QUALIFICATION_ENABLED", "1")
				fixture.setStatus(t, scheduler.DiggerJobFailed)
				token, err := fixture.db.CreateDiggerJobToken(fixture.org.ID)
				require.NoError(t, err)
				batchID := uuid.MustParse(*fixture.job.BatchID)
				child, err := fixture.db.CreateDiggerJob(batchID, serializedJobSpecWithToken(t, token.Value),
					"digger_workflow.yml", nil, nil, "lazy", "beta")
				require.NoError(t, err)
				err = fixture.db.CreateDiggerJobParentLink(fixture.job.DiggerJobID, child.DiggerJobID)
				require.NoError(t, err)
				result, err := fixture.db.ReconcileFailedDependencies(batchID)
				require.NoError(t, err)
				require.Equal(t, []string{child.DiggerJobID}, result.RetiredJobs)
			}
			fixture.deliver(t, event, command)
			locks := fixture.lockIDs(t)
			switch name {
			case "merged_close", "unmerged_close", "manual", "comment_only", "merged_nondefault", "retired_child",
				"protected_sandbox_run":
				require.Equal(t, fixture.controls, locks)
				require.True(t, slices.ContainsFunc(fixture.reports, func(s string) bool { return strings.Contains(s, "released 2 project lock") }))
				fixture.deliver(t, event, command)
				require.Equal(t, fixture.controls, fixture.lockIDs(t))
				require.False(t, fixture.tokenLive(t))
			case "selected_project":
				require.Equal(t, append(fixture.owned[1:], fixture.controls...), locks)
				require.False(t, fixture.tokenLive(t))
			default:
				require.Equal(t, append(fixture.owned, fixture.controls...), locks)
				require.True(t, fixture.tokenLive(t))
			}
			require.Zero(t, fixture.dispatches)
			require.Zero(t, fixture.checkCreates)
			var count int64
			require.NoError(t, fixture.db.GormDB.Model(&models.DiggerBatch{}).Count(&count).Error)
			require.EqualValues(t, 1, count)
		})
	}
}

type prUnlockFixture struct {
	db              *models.Database
	repo            models.Repo
	org             models.Organisation
	job             models.DiggerJob
	token           string
	owned           []uint
	controls        []uint
	pull            github.PullRequest
	controller      DiggerController
	config          string
	permission      string
	reports         []string
	runError        bool
	runStatus       string
	runAttempt      int
	runBranch       string
	runPath         string
	workflowReads   int
	pullReads       int
	hasBranch       bool
	dispatches      int
	checkCreates    int
	onRun           func()
	onPull          func()
	currentOverride func(github.PullRequest) github.PullRequest
}

func newPRUnlockFixture(t *testing.T) *prUnlockFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	t.Setenv("SEGMENT_API_KEY", "")
	t.Setenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG", "0")
	t.Setenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS", "0")
	db := CommandPostgresDB(t)
	old := models.DB
	models.DB = db
	t.Cleanup(func() { models.DB = old })
	f := &prUnlockFixture{
		db: db, config: "pr_locks: true\nprojects:\n- name: alpha\n  dir: alpha\n- name: beta\n  dir: beta\n",
		permission: "write", runStatus: "completed", runAttempt: 1, runBranch: unlockFixtureBranch,
		runPath: ".github/workflows/digger_workflow.yml",
	}
	f.org = models.Organisation{Name: "unlock-org", ExternalId: "unlock-org", ExternalSource: "test"}
	require.NoError(t, db.GormDB.Create(&f.org).Error)
	other := models.Organisation{Name: "other-org", ExternalId: "other-org", ExternalSource: "test"}
	require.NoError(t, db.GormDB.Create(&other).Error)
	f.repo = models.Repo{Name: "repo", RepoFullName: unlockFixtureRepo, OrganisationID: f.org.ID,
		GithubAppId: 1, GithubAppInstallationId: unlockFixtureInstall}
	require.NoError(t, db.GormDB.Create(&f.repo).Error)
	_, err := db.CreateGithubInstallationLink(&f.org, unlockFixtureInstall)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(unlockFixtureInstall, 1, "owner", 1, unlockFixtureRepo)
	require.NoError(t, err)
	for _, name := range []string{"alpha", "beta"} {
		lock, err := db.CreateDiggerLock(unlockFixtureRepo+"#"+name, unlockFixturePR, f.org.ID)
		require.NoError(t, err)
		f.owned = append(f.owned, lock.ID)
	}
	for _, control := range []struct {
		resource string
		pr       int
		org      uint
	}{
		{unlockFixtureRepo + "#gamma", 4, f.org.ID},
		{unlockFixtureRepo + "-prefix#alpha", unlockFixturePR, f.org.ID},
		{unlockFixtureRepo + "#alpha", unlockFixturePR, other.ID},
	} {
		lock, err := db.CreateDiggerLock(control.resource, control.pr, control.org)
		require.NoError(t, err)
		f.controls = append(f.controls, lock.ID)
	}
	head := strings.Repeat("a", 40)
	batch := models.DiggerBatch{ID: uuid.New(), VCS: models.DiggerVCSGithub,
		RepoFullName: unlockFixtureRepo, RepoOwner: "owner", RepoName: "repo",
		PrNumber: unlockFixturePR, GithubInstallationId: unlockFixtureInstall, CommitSha: head, BranchName: unlockFixtureBranch,
		BatchType: scheduler.DiggerCommandApply}
	require.NoError(t, db.GormDB.Create(&batch).Error)
	token, err := db.CreateDiggerJobToken(f.org.ID)
	require.NoError(t, err)
	f.token = token.Value
	jobSpec, err := json.Marshal(scheduler.JobJson{BackendJobToken: f.token})
	require.NoError(t, err)
	batchID := batch.ID.String()
	summary := models.DiggerJobSummary{}
	require.NoError(t, db.GormDB.Create(&summary).Error)
	f.job = models.DiggerJob{DiggerJobSummaryID: summary.ID, DiggerJobID: uuid.NewString(), BatchID: &batchID,
		ProjectName: "alpha", WorkflowFile: "digger_workflow.yml", Status: scheduler.DiggerJobSucceeded,
		WorkflowRunID: 123, WorkflowRunAttempt: 1, SerializedJobSpec: jobSpec}
	require.NoError(t, db.GormDB.Create(&f.job).Error)
	ts := github.Timestamp{Time: time.Date(2026, 12, 9, 7, 21, 6, 0, time.UTC)}
	repo := &github.Repository{ID: github.Int64(71), Name: github.String("repo"), FullName: github.String(unlockFixtureRepo),
		Owner: &github.User{Login: github.String("owner")}, CloneURL: github.String("https://fixture.invalid/repo.git"), DefaultBranch: github.String("main")}
	f.pull = github.PullRequest{ID: github.Int64(42), Number: github.Int(unlockFixturePR), State: github.String("closed"),
		Merged: github.Bool(true), ClosedAt: &ts, MergeCommitSHA: github.String(strings.Repeat("b", 40)),
		Head: &github.PullRequestBranch{Ref: github.String(unlockFixtureBranch), SHA: github.String(head), Repo: repo},
		Base: &github.PullRequestBranch{Ref: github.String("main"), Repo: repo},
	}
	client := &http.Client{Transport: commandOriginTransport(f.transport)}
	f.controller = DiggerController{GithubClientProvider: webhookCredentialsProvider{
		DiggerGithubClientMockProvider: utils.DiggerGithubClientMockProvider{MockedHTTPClient: client},
		webhookSecret:                  unlockFixtureSecret,
	}, CiBackendProvider: &failingUnlockCI{calls: &f.dispatches}}
	return f
}

func (f *prUnlockFixture) transport(r *http.Request) (*http.Response, error) {
	status, body := http.StatusOK, "{}"
	switch path := r.URL.Path; {
	case strings.HasSuffix(path, "/pulls/2"):
		f.pullReads++
		if f.onPull != nil {
			f.onPull()
		}
		pr := f.pull
		if f.currentOverride != nil {
			pr = f.currentOverride(pr)
		}
		encoded, err := json.Marshal(pr)
		if err != nil {
			return nil, err
		}
		body = string(encoded)
	case strings.HasSuffix(path, "/branches/"+unlockFixtureBranch):
		if !f.hasBranch {
			status = http.StatusNotFound
		} else {
			body = fmt.Sprintf(`{"name":%q,"commit":{"sha":%q}}`, unlockFixtureBranch, f.pull.GetHead().GetSHA())
		}
	case strings.HasSuffix(path, "/contents/digger.yml"):
		if r.URL.Query().Get("ref") != f.pull.GetHead().GetSHA() {
			return nil, fmt.Errorf("read policy outside the closed head")
		}
		body = fmt.Sprintf(`{"type":"file","encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString([]byte(f.config)))
	case strings.HasSuffix(path, "/contents/digger.yaml"):
		status = http.StatusNotFound
	case strings.HasSuffix(path, "/collaborators/operator/permission"):
		body = fmt.Sprintf(`{"permission":%q}`, f.permission)
	case strings.Contains(path, "/actions/runs/"):
		f.workflowReads++
		if f.onRun != nil {
			f.onRun()
		}
		if f.runError {
			status = http.StatusServiceUnavailable
		} else {
			runID := strings.TrimPrefix(path[strings.LastIndex(path, "/"):], "/")
			// The branch moved before dispatch, so the run reports a newer commit (#93).
			moved := strings.Repeat("c", 40)
			body = fmt.Sprintf(`{"id":%s,"run_attempt":%d,"status":%q,"conclusion":"success","event":"workflow_dispatch","path":%q,"head_sha":%q,"head_branch":%q,"repository":{"id":71,"full_name":"owner/repo"}}`, runID, f.runAttempt, f.runStatus, f.runPath, moved, f.runBranch)
		}
	case strings.HasSuffix(path, "/issues/2/comments"), strings.HasSuffix(path, "/issues/comments/9000"):
		var comment struct{ Body string }
		if err := json.NewDecoder(r.Body).Decode(&comment); err != nil {
			return nil, err
		}
		f.reports = append(f.reports, comment.Body)
		body = `{"id":9000,"html_url":"https://github.com/owner/repo/issues/2#issuecomment-9000"}`
	case strings.HasSuffix(path, "/check-runs"):
		f.checkCreates++
	default:
		return nil, fmt.Errorf("unexpected fixture API request: %s %s", r.Method, path)
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

func (f *prUnlockFixture) deliver(t *testing.T, event, command string) {
	t.Helper()
	f.deliverBeforeWorker(t, event, command)
	waitRejectionWebhook(t)
}

func (f *prUnlockFixture) deliverBeforeWorker(t *testing.T, event, command string) {
	t.Helper()
	payload := map[string]any{"action": "closed", "repository": f.pull.Base.Repo,
		"installation": map[string]any{"id": unlockFixtureInstall}, "pull_request": f.pull,
		"sender": map[string]any{"login": "operator", "id": 9, "type": "User"}}
	if event == "check_run" {
		payload["action"] = "requested_action"
		payload["check_run"] = map[string]any{"id": 123}
		payload["requested_action"] = map[string]any{"identifier": string(utils.CheckedRunActionBatchApply) + ":" + *f.job.BatchID}
	}
	if event == "issue_comment" {
		payload["action"] = "created"
		payload["issue"] = map[string]any{"number": unlockFixturePR, "pull_request": map[string]any{"url": "https://api.github.com/repos/owner/repo/pulls/2"}}
		payload["comment"] = map[string]any{"id": 99, "body": command}
	}
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/github/webhook", bytes.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("X-GitHub-Event", event)
	c.Request.Header.Set("X-GitHub-Hook-Installation-Target-ID", "1")
	c.Request.Header.Set("X-Hub-Signature-256", signGithubPayload(unlockFixtureSecret, string(body)))
	f.controller.GithubAppWebHook(c)
	require.Equal(t, http.StatusAccepted, w.Code)
}

func (f *prUnlockFixture) setStatus(t *testing.T, status scheduler.DiggerJobStatus) {
	t.Helper()
	require.NoError(t, f.db.GormDB.Model(&f.job).Update("status", status).Error)
}

// bindProtectedRun records a protected sandbox dispatch whose receipt named
// runID. gorm can't write these columns, and the check constraint needs all
// four together.
func (f *prUnlockFixture) bindProtectedRun(t *testing.T, runID int64) {
	t.Helper()
	require.NoError(t, f.db.GormDB.Exec(`UPDATE digger_jobs SET protected_workflow_commit = ?, protected_workflow_blob = ?,
		protected_workflow_spec_digest = ?, protected_workflow_run_id = ? WHERE id = ?`,
		strings.Repeat("d", 40), strings.Repeat("e", 40), strings.Repeat("f", 64), runID, f.job.ID).Error)
	f.runBranch = config.SandboxWorkflowBranch
	f.runPath = ".github/workflows/" + config.SandboxWorkflowFile
}

func (f *prUnlockFixture) lockIDs(t *testing.T) []uint {
	t.Helper()
	var locks []uint
	require.NoError(t, f.db.GormDB.Model(&models.DiggerLock{}).Order("id").Pluck("id", &locks).Error)
	return locks
}

func (f *prUnlockFixture) tokenLive(t *testing.T) bool {
	t.Helper()
	token, err := f.db.GetJobToken(f.token)
	require.NoError(t, err)
	return token != nil
}

type failingUnlockCI struct{ calls *int }

func (f *failingUnlockCI) GetCiBackend(ci_backends.CiBackendOptions) (ci_backends.CiBackend, error) {
	*f.calls++
	return nil, fmt.Errorf("unexpected CI backend lookup in unlock fixture")
}

func (f *prUnlockFixture) observe(t *testing.T, project string) models.PlanContextLock {
	t.Helper()
	binding, err := f.db.PlanContextBinding(t.Context(), f.org.ExternalId, f.org.ExternalSource, f.repo.ID)
	require.NoError(t, err)
	locks, err := f.db.PlanContextLocks(t.Context(), f.org.ExternalId, f.org.ExternalSource, binding, []string{project})
	require.NoError(t, err)
	require.Len(t, locks, 1)
	return locks[0]
}

func TestOwnedPRUnlockPostgresRetryAndReplacement(t *testing.T) {
	f := newPRUnlockFixture(t)
	held := f.observe(t, "beta")
	require.Equal(t, "held", held.State)
	require.Equal(t, []models.PlanContextLockOwner{{RowID: f.owned[1], PRNumber: unlockFixturePR}}, held.Owners)
	// The runner has already sent its final callback but its provider run
	// is still stopping, as observed on the production #3606 close.
	f.runStatus = "in_progress"
	f.deliver(t, "pull_request", "")
	require.Equal(t, held, f.observe(t, "beta"))

	// Even a competing plan cannot take a project merely because the owner
	// has closed. Use the same native GitHub lock adapter as the PR handler.
	lockForPR := func() error {
		return backendlocking.PerformPRLockingActionOn(f.db, &digger_config.DiggerConfig{PrLocks: true},
			f.org.ID, githubExplicitLockRelease{ci.PullRequestService(nil)}, unlockFixtureRepo, 4,
			[]digger_config.Project{{Name: "beta"}}, scheduler.DiggerCommandPlan, nil)
	}
	var conflict locking.ProjectLockConflict
	require.ErrorAs(t, lockForPR(), &conflict)
	require.Equal(t, unlockFixturePR, conflict.Holder)

	f.runStatus = "completed"
	// A new controller with no memory of the signed delivery loads the
	// due closure from PostgreSQL. No manual comment is sent.
	replacementController := DiggerController{GithubClientProvider: f.controller.GithubClientProvider, CiBackendProvider: f.controller.CiBackendProvider}
	replacementController.retryDuePRLockCleanups(t.Context(), time.Now().UTC().Add(time.Minute))
	cleared := f.observe(t, "beta")
	require.Equal(t, "unlocked", cleared.State)

	// Simulate middleware authenticating before cleanup acquired the job lock.
	// The registered callback cannot start the now-revoked job after cleanup.
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/repos/owner-repo/projects/alpha/jobs/"+f.job.DiggerJobID+"/set-status",
		strings.NewReader(`{"status":"started","timestamp":"2026-12-09T07:22:00Z","workflow_run_id":123,"workflow_run_attempt":2,"workflow_url":"https://github.com/owner/repo/actions/runs/123"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Params = gin.Params{{Key: "jobId", Value: f.job.DiggerJobID}}
	c.Set(middleware.ORGANISATION_ID_KEY, f.org.ID)
	c.Set(middleware.ACCESS_LEVEL_KEY, models.CliJobAccessType)
	c.Set(middleware.JOB_TOKEN_KEY, f.token)
	f.controller.SetJobStatusForProject(c)
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	var untouched models.DiggerJob
	require.NoError(t, f.db.GormDB.First(&untouched, f.job.ID).Error)
	require.Equal(t, scheduler.DiggerJobSucceeded, untouched.Status)

	require.NoError(t, lockForPR())
	replacement := f.observe(t, "beta")
	require.Equal(t, "held", replacement.State)
	require.Len(t, replacement.Owners, 1)
	require.Equal(t, 4, replacement.Owners[0].PRNumber)
	require.NotEqual(t, held.Owners[0].RowID, replacement.Owners[0].RowID)
	f.deliver(t, "pull_request", "")
	require.Equal(t, replacement, f.observe(t, "beta"))
	readbacks, err := json.Marshal([]models.PlanContextLock{held, cleared, replacement})
	require.NoError(t, err)
	t.Logf("plan-context readbacks %s", readbacks)
}

func TestOwnedPRUnlockPostgresFortyFourJobs(t *testing.T) {
	f := newPRUnlockFixture(t)
	var template models.DiggerBatch
	require.NoError(t, f.db.GormDB.First(&template, "id = ?", f.job.BatchID).Error)
	batchID := *f.job.BatchID
	for number := 1; number < 44; number++ {
		if number%11 == 0 {
			batch := template
			batch.ID = uuid.New()
			require.NoError(t, f.db.GormDB.Create(&batch).Error)
			batchID = batch.ID.String()
		}
		token, err := f.db.CreateDiggerJobToken(f.org.ID)
		require.NoError(t, err)
		job := f.job
		job.ID = 0
		job.DiggerJobID = uuid.NewString()
		job.WorkflowRunID += int64(number)
		id := batchID
		job.BatchID = &id
		job.SerializedJobSpec = serializedJobSpecWithToken(t, token.Value)
		require.NoError(t, f.db.GormDB.Create(&job).Error)
	}
	observed := make(map[string]int)
	query := func(tx *gorm.DB) {
		if tx.Statement.Table != "" {
			observed[tx.Statement.Table]++
		}
	}
	require.NoError(t, f.db.GormDB.Callback().Query().Before("gorm:query").Register("unlock:count_query", query))
	require.NoError(t, f.db.GormDB.Callback().Row().Before("gorm:row").Register("unlock:count_row", query))
	require.NoError(t, f.db.GormDB.Callback().Delete().Before("gorm:delete").Register("unlock:count_deletion", query))
	var globalScans int
	require.NoError(t, f.db.GormDB.Callback().Row().Before("gorm:row").Register("unlock:count_proof_scan", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "uniquely_bound") {
			globalScans++
		}
	}))
	f.deliver(t, "pull_request", "")
	require.Equal(t, f.controls, f.lockIDs(t))
	require.Equal(t, 44, f.workflowReads)
	require.Equal(t, 2, f.pullReads)
	require.Equal(t, 1, globalScans)
	require.LessOrEqual(t, observed["job_tokens"], 4)
	var liveTokens int64
	require.NoError(t, f.db.GormDB.Model(&models.JobToken{}).Count(&liveTokens).Error)
	require.Zero(t, liveTokens)
	t.Logf("44 jobs: %d workflow reads, %d PR reads, %d shared-token scan, bounded table operations %v", f.workflowReads, f.pullReads, globalScans, observed)
}

func TestOwnedPRUnlockPostgresRestartsAfterAcknowledgment(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopened-%t", reopen), func(t *testing.T) {
			f := newPRUnlockFixture(t)
			allowOriginalExit := make(chan struct{})
			f.onPull = func() {
				<-allowOriginalExit
				// Interrupt the original registered handler before it can
				// read any provider state or bind the intent to lock rows.
				runtime.Goexit()
			}
			f.deliverBeforeWorker(t, "pull_request", "")
			var queued models.PRLockCleanup
			require.NoError(t, f.db.GormDB.First(&queued).Error)
			require.Nil(t, queued.LockIDs, "202 is backed by the signed identity alone")
			require.NotNil(t, queued.DueAt)
			require.Equal(t, f.pull.GetHead().GetSHA(), queued.HeadSHA)
			require.Equal(t, append(f.owned, f.controls...), f.lockIDs(t))
			close(allowOriginalExit)
			waitRejectionWebhook(t)

			f.onPull = nil
			if reopen {
				f.currentOverride = func(pr github.PullRequest) github.PullRequest {
					pr.State, pr.Merged = github.String("open"), github.Bool(false)
					return pr
				}
			}
			replacement := DiggerController{
				GithubClientProvider: f.controller.GithubClientProvider,
				CiBackendProvider:    f.controller.CiBackendProvider,
			}
			replacement.retryDuePRLockCleanups(t.Context(), time.Now().Add(time.Minute))
			require.NoError(t, f.db.GormDB.First(&queued, "key = ?", queued.Key).Error)
			require.NotNil(t, queued.CompletedAt)
			if reopen {
				require.Equal(t, append(f.owned, f.controls...), f.lockIDs(t))
				require.True(t, f.tokenLive(t))
			} else {
				require.Equal(t, f.controls, f.lockIDs(t))
				require.False(t, f.tokenLive(t))
			}
			require.Zero(t, f.dispatches)
			require.Zero(t, f.checkCreates)
		})
	}
}

func TestOwnedPRUnlockPostgresNoOwnedRowsNeedsNoProvider(t *testing.T) {
	f := newPRUnlockFixture(t)
	require.NoError(t, f.db.DeleteAllLocksAcquiredByPR(unlockFixturePR, unlockFixtureRepo, f.org.ID))
	closed := github.PullRequestEvent{Action: github.String("closed"), Repo: f.pull.Base.Repo,
		PullRequest: &f.pull, Installation: &github.Installation{ID: github.Int64(unlockFixtureInstall)}}
	require.NoError(t, stageSignedPRClose(t.Context(), &closed, 1))
	replacement := DiggerController{}
	replacement.retryDuePRLockCleanups(t.Context(), time.Now().Add(time.Minute))
	require.NoError(t, stageSignedPRClose(t.Context(), &closed, 1))
	queued, err := f.db.DuePRLockCleanups(t.Context(), time.Now().Add(time.Minute), 10)
	require.NoError(t, err)
	require.Empty(t, queued)
	require.Equal(t, f.controls, f.lockIDs(t))
	require.Zero(t, f.pullReads)
	require.Zero(t, f.workflowReads)
}
