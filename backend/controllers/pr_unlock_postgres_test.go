package controllers

import (
	"bytes"
	"cmp"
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
	backendlocking "github.com/diggerhq/digger/backend/locking"
	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/ci"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/gin-gonic/gin"
	"github.com/google/go-github/v61/github"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

const unlockFixtureSecret = "pr-unlock-fixture"
const unlockFixtureRepo = "owner/repo"
const unlockFixtureInstall = 23
const unlockFixturePR = 2

// A closed PR's locks are released without a checkout and without waiting for
// its runs. A comment on a closed PR reads the same head-commit policy.
func TestOwnedPRUnlockPostgres(t *testing.T) {
	applyOnMerge := "workflows:\n  default:\n    workflow_configuration:\n      on_commit_to_default: [digger apply]\n"
	for _, tc := range []struct {
		name    string
		event   string
		command string
		setup   func(*prUnlockFixture)
		keep    []int // indexes of fixture.owned that stay locked
		report  string
	}{
		{name: "merged_close", report: "Digger released 2 project lock"},
		{name: "unmerged_close", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) {
			f.pull.Merged, f.pull.MergeCommitSHA = github.Bool(false), nil
		}},
		{name: "intact_branch", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) { f.hasBranch = true }},
		{name: "active_run", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) {
			f.setStatus(scheduler.DiggerJobStarted)
			f.runStatus = "in_progress"
		}},
		{name: "invalid_policy", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) { f.config = "projects: [" }},
		{name: "apply_on_merge_branch_gone", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) { f.config += applyOnMerge }},
		{name: "apply_on_merge_into_release", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) {
			f.pull.Base.Ref = github.String("release")
			f.config += applyOnMerge
		}},
		{name: "comment_only_mode", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) {
			f.t.Setenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS", "1")
		}},
		{name: "no_owned_locks", setup: func(f *prUnlockFixture) {
			require.NoError(f.t, f.db.DeleteAllLocksAcquiredByPR(unlockFixturePR, unlockFixtureRepo, f.org.ID))
		}},
		{name: "other_owner_replaces_lock", keep: []int{0}, report: "Digger released 1 project lock", setup: func(f *prUnlockFixture) {
			f.onPull = func() {
				require.NoError(f.t, f.db.GormDB.Model(&models.DiggerLock{}).Where("id = ?", f.owned[0]).Update("lock_id", 4).Error)
			}
		}},
		{name: "stale_close_after_reopen", keep: []int{0, 1}, setup: func(f *prUnlockFixture) {
			f.currentOverride = func(p github.PullRequest) github.PullRequest {
				p.State, p.Merged = github.String("open"), github.Bool(false)
				return p
			}
		}},
		{name: "custom_config_file", report: "Digger released 2 project lock", setup: func(f *prUnlockFixture) {
			// With the branch intact, reading the wrong file would fall back to the checkout and keep the locks.
			f.t.Setenv("DIGGER_FILENAME", "ops/digger.yml")
			f.configName, f.hasBranch = "ops/digger.yml", true
		}},
		{name: "comment", event: "issue_comment", report: "`digger unlock` released 2 project lock"},
		{name: "comment_intact_branch", event: "issue_comment", report: "`digger unlock` released 2 project lock", setup: func(f *prUnlockFixture) { f.hasBranch = true }},
		{name: "comment_project", event: "issue_comment", command: "digger unlock -p alpha", keep: []int{1}, report: "`digger unlock` released 1 project lock"},
		{name: "comment_directory", event: "issue_comment", command: "digger unlock -d alpha", keep: []int{0, 1}, report: "use a bare `digger unlock`"},
		{name: "comment_without_write", event: "issue_comment", keep: []int{0, 1}, report: "requires repository write access", setup: func(f *prUnlockFixture) { f.permission = "read" }},
		{name: "plan_comment", event: "issue_comment", command: "digger plan", keep: []int{0, 1}, setup: func(f *prUnlockFixture) { f.hasBranch = true }},
		{name: "check_action", event: "check_run", keep: []int{0, 1}, setup: func(f *prUnlockFixture) { f.hasBranch = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPRUnlockFixture(t)
			event, command := cmp.Or(tc.event, "pull_request"), cmp.Or(tc.command, "digger unlock")
			if tc.setup != nil {
				tc.setup(f)
			}
			want := slices.Clone(f.controls)
			for _, i := range tc.keep {
				want = append(want, f.owned[i])
			}
			slices.Sort(want)
			f.deliver(t, event, command)
			require.Equal(t, want, f.lockIDs(t))
			if tc.report == "" {
				require.Empty(t, f.reports)
			} else {
				require.True(t, slices.ContainsFunc(f.reports, func(s string) bool { return strings.Contains(s, tc.report) }), f.reports)
			}
			f.deliver(t, event, command)
			require.Equal(t, want, f.lockIDs(t), "a redelivery changes nothing")
			require.Zero(t, f.workflowReads)
			require.True(t, f.tokenLive(t), "a closed PR's release leaves job credentials alone")
			require.Zero(t, f.dispatches)
			require.Zero(t, f.checkCreates)
			var count int64
			require.NoError(t, f.db.GormDB.Model(&models.DiggerBatch{}).Count(&count).Error)
			require.EqualValues(t, 1, count)
		})
	}
}

// A close whose policy can't be read yet keeps its locks, and the backend
// releases them once it can read the policy.
func TestOwnedPRUnlockPostgresRetriesUnreadablePolicy(t *testing.T) {
	f := newPRUnlockFixture(t)
	f.hasBranch = true
	f.policyStatus = http.StatusServiceUnavailable
	f.deliver(t, "pull_request", "")
	require.Equal(t, slices.Concat(f.owned, f.controls), f.lockIDs(t))

	f.policyStatus = 0
	replacement := DiggerController{GithubClientProvider: f.controller.GithubClientProvider, CiBackendProvider: f.controller.CiBackendProvider}
	replacement.retryDuePRLockCleanups(t.Context(), time.Now().UTC().Add(time.Minute))
	require.Equal(t, f.controls, f.lockIDs(t))
	require.Zero(t, f.workflowReads)
}

// An open PR's unlock still waits until every run it recorded has stopped.
func TestOpenPRUnlockPostgresWaitsForStoppedWork(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*prUnlockFixture)
		err   error
	}{
		{name: "stopped"},
		{name: "retired_child", setup: func(f *prUnlockFixture) {
			f.t.Setenv("DIGGER_DEPENDENCY_RETIREMENT_QUALIFICATION_ENABLED", "1")
			f.setStatus(scheduler.DiggerJobFailed)
			token, err := f.db.CreateDiggerJobToken(f.org.ID)
			require.NoError(f.t, err)
			batchID := uuid.MustParse(*f.job.BatchID)
			child, err := f.db.CreateDiggerJob(batchID, serializedJobSpecWithToken(f.t, token.Value),
				"digger_workflow.yml", nil, nil, "lazy", "beta")
			require.NoError(f.t, err)
			require.NoError(f.t, f.db.CreateDiggerJobParentLink(f.job.DiggerJobID, child.DiggerJobID))
			result, err := f.db.ReconcileFailedDependencies(batchID)
			require.NoError(f.t, err)
			require.Equal(f.t, []string{child.DiggerJobID}, result.RetiredJobs)
		}},
		{name: "live_work", err: models.ErrPRUnlockWorkUnverified, setup: func(f *prUnlockFixture) { f.setStatus(scheduler.DiggerJobStarted) }},
		{name: "queued_child", err: models.ErrPRUnlockWorkUnverified, setup: func(f *prUnlockFixture) { f.setStatus(scheduler.DiggerJobQueuedForRun) }},
		{name: "unreadable_work", err: models.ErrPRUnlockWorkUnverified, setup: func(f *prUnlockFixture) { f.runError = true }},
		{name: "active_rerun", err: models.ErrPRUnlockWorkUnverified, setup: func(f *prUnlockFixture) {
			f.runStatus, f.runAttempt = "in_progress", 2
		}},
		{name: "other_owner_replaces_lock", err: models.ErrPRUnlockChanged, setup: func(f *prUnlockFixture) {
			f.onRun = func() {
				require.NoError(f.t, f.db.GormDB.Model(&models.DiggerLock{}).Where("id = ?", f.owned[0]).Update("lock_id", 4).Error)
			}
		}},
		{name: "shared_token", err: models.ErrPRUnlockWorkUnverified, setup: func(f *prUnlockFixture) {
			clone := f.job
			clone.ID = 0
			clone.DiggerJobID = uuid.NewString()
			require.NoError(f.t, f.db.GormDB.Create(&clone).Error)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPRUnlockFixture(t)
			if tc.setup != nil {
				tc.setup(f)
			}
			count, err := f.unlockOpen(t)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
				require.True(t, f.tokenLive(t))
				require.Equal(t, slices.Concat(f.owned, f.controls), f.lockIDs(t))
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 2, count)
			require.Equal(t, f.controls, f.lockIDs(t))
			require.False(t, f.tokenLive(t))
			// A callback authenticated before the release can't start the job afterwards.
			require.Equal(t, http.StatusForbidden, f.startCallback(t))
		})
	}
}

type prUnlockFixture struct {
	t               *testing.T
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
	configName      string
	policyStatus    int
	runStatus       string
	runAttempt      int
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
		t: t, db: db, config: "pr_locks: true\nprojects:\n- name: alpha\n  dir: alpha\n- name: beta\n  dir: beta\n",
		permission: "write", runStatus: "completed", runAttempt: 1, configName: "digger.yml",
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
		PrNumber: unlockFixturePR, GithubInstallationId: unlockFixtureInstall, CommitSha: head,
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
		Head: &github.PullRequestBranch{Ref: github.String("gone"), SHA: github.String(head), Repo: repo},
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
	case strings.HasSuffix(path, "/branches/gone"):
		if !f.hasBranch {
			status = http.StatusNotFound
		} else {
			body = fmt.Sprintf(`{"name":"gone","commit":{"sha":%q}}`, f.pull.GetHead().GetSHA())
		}
	case strings.HasSuffix(path, "/contents/"+f.configName) && f.policyStatus != 0:
		status = f.policyStatus
	case strings.HasSuffix(path, "/contents/"+f.configName):
		if r.URL.Query().Get("ref") != f.pull.GetHead().GetSHA() {
			return nil, fmt.Errorf("read policy outside the closed head")
		}
		body = fmt.Sprintf(`{"type":"file","encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString([]byte(f.config)))
	case strings.Contains(path, "/contents/"):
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
			body = fmt.Sprintf(`{"id":%s,"run_attempt":%d,"status":%q,"conclusion":"success","event":"workflow_dispatch","path":".github/workflows/digger_workflow.yml","head_sha":%q,"repository":{"id":71,"full_name":"owner/repo"}}`, runID, f.runAttempt, f.runStatus, f.pull.GetHead().GetSHA())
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

func (f *prUnlockFixture) setStatus(status scheduler.DiggerJobStatus) {
	f.t.Helper()
	require.NoError(f.t, f.db.GormDB.Model(&f.job).Update("status", status).Error)
}

// startCallback reports a new attempt with the job's token, as middleware
// would after authenticating it, and returns the HTTP status.
func (f *prUnlockFixture) startCallback(t *testing.T) int {
	t.Helper()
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
	return w.Code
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

// unlockOpen runs an authorized `digger unlock` comment's release on an open PR.
func (f *prUnlockFixture) unlockOpen(t *testing.T) (int64, error) {
	t.Helper()
	f.pull.State, f.pull.Merged, f.pull.ClosedAt, f.pull.MergeCommitSHA = github.String("open"), github.Bool(false), nil, nil
	gh, _, err := utils.GetGithubService(f.controller.GithubClientProvider, unlockFixtureInstall, unlockFixtureRepo, "owner", "repo")
	require.NoError(t, err)
	scope := models.PRUnlockScope{OrganisationID: f.org.ID, InstallationID: unlockFixtureInstall, Repo: unlockFixtureRepo, Number: unlockFixturePR}
	pull := f.pull
	return finishOrRetryPRUnlock(t.Context(), f.db, gh, scope, f.pull.Base.Repo.GetID(), &pull, 99)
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

// After a close releases a project and another PR takes it, a redelivered
// close leaves the new holder alone.
func TestOwnedPRUnlockPostgresRedeliveredCloseKeepsReplacement(t *testing.T) {
	f := newPRUnlockFixture(t)
	held := f.observe(t, "beta")
	f.deliver(t, "pull_request", "")
	require.Equal(t, "unlocked", f.observe(t, "beta").State)
	require.NoError(t, backendlocking.PerformPRLockingActionOn(f.db, &digger_config.DiggerConfig{PrLocks: true},
		f.org.ID, githubExplicitLockRelease{ci.PullRequestService(nil)}, unlockFixtureRepo, 4,
		[]digger_config.Project{{Name: "beta"}}, scheduler.DiggerCommandPlan, nil))
	replacement := f.observe(t, "beta")
	require.Equal(t, "held", replacement.State)
	require.Len(t, replacement.Owners, 1)
	require.Equal(t, 4, replacement.Owners[0].PRNumber)
	require.NotEqual(t, held.Owners[0].RowID, replacement.Owners[0].RowID)
	f.deliver(t, "pull_request", "")
	require.Equal(t, replacement, f.observe(t, "beta"))
}

func TestOpenPRUnlockPostgresFortyFourJobs(t *testing.T) {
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
	count, err := f.unlockOpen(t)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	require.Equal(t, f.controls, f.lockIDs(t))
	require.Equal(t, 44, f.workflowReads)
	require.Equal(t, 1, f.pullReads)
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
			} else {
				require.Equal(t, f.controls, f.lockIDs(t))
			}
			require.True(t, f.tokenLive(t))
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

// A close releases the locks and retires a job that was still waiting, so the
// job can't start once the PR no longer holds its locks.
func TestOwnedPRUnlockPostgresCloseRetiresWaitingJob(t *testing.T) {
	f := newPRUnlockFixture(t)
	t.Setenv("DIGGER_DEPENDENCY_RETIREMENT_QUALIFICATION_ENABLED", "1")
	token, err := f.db.CreateDiggerJobToken(f.org.ID)
	require.NoError(t, err)
	child, err := f.db.CreateDiggerJob(uuid.MustParse(*f.job.BatchID), serializedJobSpecWithToken(t, token.Value),
		"digger_workflow.yml", nil, nil, "lazy", "beta")
	require.NoError(t, err)
	require.NoError(t, f.db.CreateDiggerJobParentLink(f.job.DiggerJobID, child.DiggerJobID))
	f.pull.ClosedAt = &github.Timestamp{Time: time.Now().UTC().Add(time.Minute)}
	f.deliver(t, "pull_request", "")
	require.Equal(t, f.controls, f.lockIDs(t))
	saved, err := f.db.GetDiggerJob(child.DiggerJobID)
	require.NoError(t, err)
	require.NotNil(t, saved.DependencyRetiredAt)
	require.Equal(t, "PR closed before it was dispatched", saved.DependencySkipReason())
}

// An unlock comment on a closed PR records the close itself, in case the close
// webhook is late or lost, so the PR's waiting jobs can't start without locks.
func TestOwnedPRUnlockPostgresCommentRecordsClose(t *testing.T) {
	f := newPRUnlockFixture(t)
	t.Setenv("DIGGER_DEPENDENCY_RETIREMENT_QUALIFICATION_ENABLED", "1")
	token, err := f.db.CreateDiggerJobToken(f.org.ID)
	require.NoError(t, err)
	child, err := f.db.CreateDiggerJob(uuid.MustParse(*f.job.BatchID), serializedJobSpecWithToken(t, token.Value),
		"digger_workflow.yml", nil, nil, "lazy", "beta")
	require.NoError(t, err)
	f.pull.ClosedAt = &github.Timestamp{Time: time.Now().UTC().Add(time.Minute)}
	f.deliver(t, "issue_comment", "digger unlock")
	require.Equal(t, f.controls, f.lockIDs(t))
	saved, err := f.db.GetDiggerJob(child.DiggerJobID)
	require.NoError(t, err)
	require.NotNil(t, saved.DependencyRetiredAt)
}
