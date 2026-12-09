package controllers

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/diggerhq/digger/backend/background"
	"github.com/diggerhq/digger/backend/ci_backends"
	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/locking"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/diggerhq/digger/libs/spec"
	"github.com/gin-gonic/gin"
	"github.com/google/go-github/v61/github"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type readyPipelineCI struct {
	requested []spec.Spec
}

func (c *readyPipelineCI) GetCiBackend(ci_backends.CiBackendOptions) (ci_backends.CiBackend, error) {
	return c, nil
}

func (c *readyPipelineCI) GetWorkflowUrl(spec.Spec) (string, error) { return "", nil }

func (c *readyPipelineCI) TriggerWorkflow(job spec.Spec, _, _ string) error {
	var attempt models.ReadyPlanAttempt
	if err := models.DB.GormDB.Where("state = ?", models.ReadyPlanBatchRecorded).Take(&attempt).Error; err != nil {
		return err
	}
	jobs, err := models.DB.ReadyPlanJobs(context.Background(), *attempt.BatchID)
	if err != nil || len(jobs) != 2 {
		return fmt.Errorf("attributed Ready jobs missing before trigger: %w", err)
	}
	c.requested = append(c.requested, job)
	return nil
}

type readyPipeline struct {
	controller DiggerController
	db         *models.Database
	org        models.Organisation
	repo       models.Repo
	ci         *readyPipelineCI
	checks     int
	event      github.PullRequestEvent
	timeline   string
	onFileRead func()
	onCheckRun func()
}

func newReadyPipeline(t *testing.T) *readyPipeline {
	const config = "pr_locks: true\nallow_draft_prs: false\nprojects:\n- name: first\n  dir: dev\n  workflow: default\n- name: held\n  dir: dev\n  workflow: default\n"
	return newReadyPipelineWithConfig(t, config)
}

func newReadyPipelineWithConfig(t *testing.T, config string) *readyPipeline {
	t.Helper()
	gin.SetMode(gin.TestMode)
	t.Setenv("SEGMENT_API_KEY", "")
	t.Setenv("DIGGER_CONFIG_REPO_CACHE_ENABLED", "0")
	t.Setenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG", "0")
	t.Setenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS", "0")
	t.Setenv(readyPlanCutoverEnv, "2026-12-08T14:00:00Z")
	cloneURL, head := commandPipelineCheckout(t, config)
	when := time.Date(2026, 12, 8, 14, 30, 0, 0, time.UTC)
	base := strings.Repeat("b", 40)
	db, org, repo := commandPipelineDBFor(t, "owner/repo", 23)
	require.NoError(t, db.GormDB.Model(&repo).Updates(map[string]any{
		"github_app_id": int64(1), "github_app_installation_id": int64(23),
	}).Error)
	require.NoError(t, db.GormDB.AutoMigrate(&models.ReadyPlanAttempt{}, &models.DiggerLock{}))
	require.NoError(t, db.GormDB.Exec("CREATE UNIQUE INDEX ready_pipeline_delivery ON ready_plan_attempts(app_id, installation_id, delivery_id)").Error)
	p := &readyPipeline{db: db, org: org, repo: repo, ci: &readyPipelineCI{}}
	payload := fmt.Sprintf(`{"action":"ready_for_review","number":2,
		"pull_request":{"id":42,"number":2,"state":"open","draft":false,"updated_at":%q,
			"head":{"ref":"feature","sha":%q},"base":{"ref":"main","sha":%q,"repo":{"id":71,"full_name":"owner/repo"}}},
		"repository":{"id":71,"name":"repo","full_name":"owner/repo","default_branch":"main","owner":{"login":"owner"},"clone_url":%q},
		"installation":{"id":23},"sender":{"id":17,"login":"requester"}}`, when.Format(time.RFC3339), head, base, cloneURL)
	require.NoError(t, json.Unmarshal([]byte(payload), &p.event))
	p.timeline = readyPipelineTimeline(101, when)
	pull := fmt.Sprintf(`{"id":42,"number":2,"state":"open","draft":false,"head":{"ref":"feature","sha":%q},"base":{"ref":"main","sha":%q,"repo":{"id":71,"full_name":"owner/repo"}}}`, head, base)
	transport := commandOriginTransport(func(r *http.Request) (*http.Response, error) {
		status, body := http.StatusOK, "{}"
		switch {
		case r.URL.Path == "/repos/owner/repo":
			body = `{"id":71,"full_name":"owner/repo"}`
		case strings.HasSuffix(r.URL.Path, "/issues/2/timeline"):
			body = p.timeline
		case strings.HasSuffix(r.URL.Path, "/pulls/2"):
			body = pull
		case strings.HasSuffix(r.URL.Path, "/pulls/77"):
			body = `{"number":77,"state":"open"}`
		case strings.HasSuffix(r.URL.Path, "/pulls/2/files"):
			if p.onFileRead != nil {
				p.onFileRead()
			}
			body = `[{"filename":"dev/main.tf"}]`
		case strings.HasSuffix(r.URL.Path, "/pulls/2/merge"):
			status = http.StatusNotFound
		case strings.HasSuffix(r.URL.Path, "/contents/digger.yml"):
			body = fmt.Sprintf(`{"type":"file","encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString([]byte(config)))
		case strings.HasSuffix(r.URL.Path, "/reviews"), strings.HasSuffix(r.URL.Path, "/teams"):
			body = "[]"
		case strings.Contains(r.URL.Path, "/issues/") && strings.HasSuffix(r.URL.Path, "/comments"):
			body = `{"id":9000,"html_url":"https://github.com/owner/repo/issues/2#issuecomment-9000"}`
		case strings.Contains(r.URL.Path, "/issues/comments/"):
			body = `{"id":9000}`
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			p.checks++
			if p.onCheckRun != nil {
				p.onCheckRun()
			}
			body = fmt.Sprintf(`{"id":%d}`, 1000+p.checks)
		case strings.Contains(r.URL.Path, "/check-runs/"):
			body = `{"id":1001,"name":"held/plan","status":"in_progress","output":{"title":"Plan","summary":"Running"}}`
		default:
			return nil, fmt.Errorf("unexpected GitHub request: %s %s", r.Method, r.URL.Path)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})
	provider := webhookCredentialsProvider{
		DiggerGithubClientMockProvider: utils.DiggerGithubClientMockProvider{MockedHTTPClient: &http.Client{Transport: transport}},
		webhookSecret:                  "ready-pipeline-test",
	}
	p.controller = DiggerController{GithubClientProvider: provider, CiBackendProvider: p.ci}
	return p
}

func readyPipelineTimeline(eventID int, at time.Time) string {
	return fmt.Sprintf(`[{"id":%d,"event":"ready_for_review","created_at":%q,"actor":{"id":17}}]`, eventID, at.Format(time.RFC3339))
}

func (p *readyPipeline) deliver(t *testing.T, delivery string, signed bool) {
	t.Helper()
	payload, err := json.Marshal(p.event)
	require.NoError(t, err)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/github/webhook", bytes.NewReader(payload))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("X-GitHub-Event", "pull_request")
	c.Request.Header.Set("X-GitHub-Delivery", delivery)
	c.Request.Header.Set("X-GitHub-Hook-Installation-Target-ID", "1")
	want := http.StatusBadRequest
	if signed {
		c.Request.Header.Set("X-Hub-Signature-256", signGithubPayload("ready-pipeline-test", string(payload)))
		want = http.StatusAccepted
	}
	p.controller.GithubAppWebHook(c)
	require.Equal(t, want, w.Code)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	require.Zero(t, background.Wait(ctx))
}

func (p *readyPipeline) read(t *testing.T, id int, org, head string, wantStatus int) map[string]any {
	t.Helper()
	const token = "ready-reader-fixture"
	t.Setenv("DIGGER_INTERNAL_SECRET", token)
	router := gin.New()
	api := router.Group("/api/repos", middleware.InternalApiAuth(), middleware.HeadersApiAuth())
	p.controller.RegisterReadyOutcomeAPI(api, strings.Repeat("c", 40))
	w := httptest.NewRecorder()
	path := fmt.Sprintf("/api/repos/%d/pulls/%d/ready-outcomes/%d?head_sha=%s&installation_id=%d",
		p.repo.ID, p.event.GetPullRequest().GetNumber(), id, head, p.event.GetInstallation().GetID())
	request := httptest.NewRequest(http.MethodGet, path, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("DIGGER_ORG_ID", org)
	request.Header.Set("DIGGER_ORG_SOURCE", "test")
	request.Header.Set("DIGGER_USER_ID", "ready-reader")
	router.ServeHTTP(w, request)
	require.Equal(t, wantStatus, w.Code, w.Body.String())
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	return body
}

func TestRegisteredReadyOutcomeRejectsAndFencesOnlyOriginalOccurrence(t *testing.T) {
	p := newReadyPipeline(t)
	head := p.event.GetPullRequest().GetHead().GetSHA()
	firstDelivery := "781ceb77-193a-4c1c-88bf-594f5be06ad3"
	nextDelivery := "eb6a64cc-9081-44e8-86dd-e2fb0ce97f78"
	project := locking.ProjectLockResource(p.repo.RepoFullName, "held")
	holder, err := p.db.CreateDiggerLock(project, 77, p.org.ID)
	require.NoError(t, err)
	p.deliver(t, firstDelivery, false)
	require.Equal(t, "unrecorded", p.read(t, 101, p.org.ExternalId, head, http.StatusOK)["state"])
	p.deliver(t, firstDelivery, true)
	refusal := p.read(t, 101, p.org.ExternalId, head, http.StatusOK)
	require.Equal(t, "rejected_lock", refusal["state"])
	require.Equal(t, true, refusal["terminal_without_dispatch"])
	require.Zero(t, p.checks)
	require.Empty(t, p.ci.requested)
	var locks []models.DiggerLock
	require.NoError(t, p.db.GormDB.Find(&locks).Error)
	require.Len(t, locks, 1)
	require.Equal(t, holder.ID, locks[0].ID, "the free project acquired no partial lock")
	p.read(t, 101, "other-org", head, http.StatusNotFound)
	p.read(t, 101, p.org.ExternalId, strings.Repeat("d", 40), http.StatusConflict)

	require.NoError(t, p.db.DeleteAllLocksAcquiredByPR(77, p.repo.RepoFullName, p.org.ID))
	t.Setenv(readyPlanCutoverEnv, "")
	p.deliver(t, firstDelivery, true)
	p.deliver(t, nextDelivery, true)
	require.Zero(t, p.checks)
	require.Empty(t, p.ci.requested)
	current := p.read(t, 101, p.org.ExternalId, head, http.StatusOK)
	require.Equal(t, refusal, current)

	at := p.event.GetPullRequest().GetUpdatedAt().Add(time.Second)
	p.event.PullRequest.UpdatedAt = &github.Timestamp{Time: at}
	p.timeline = readyPipelineTimeline(102, at)
	p.deliver(t, "91dc7549-d77d-4418-8da1-bf930c76e2ba", true)
	accepted := p.read(t, 102, p.org.ExternalId, head, http.StatusOK)
	require.Equal(t, "batch_recorded", accepted["state"])
	require.Equal(t, false, accepted["terminal_without_dispatch"])
	require.Len(t, accepted["jobs"], 2)
	require.Len(t, p.ci.requested, 2)
}

func TestRegisteredReadyPreservesLargerConfiguredProjectLimit(t *testing.T) {
	var config strings.Builder
	config.WriteString("pr_locks: true\nallow_draft_prs: false\nprojects:\n")
	for i := range models.MaxPlanContextLockResources + 1 {
		fmt.Fprintf(&config, "- name: project-%04d\n  dir: dev\n  workflow: default\n", i)
	}
	p := newReadyPipelineWithConfig(t, config.String())
	head := p.event.GetPullRequest().GetHead().GetSHA()
	_, err := p.db.CreateDiggerLock(locking.ProjectLockResource(p.repo.RepoFullName, "project-0000"), 77, p.org.ID)
	require.NoError(t, err)
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	response := p.read(t, 101, p.org.ExternalId, head, http.StatusOK)
	require.Equal(t, "rejected_lock", response["state"], "the approved automatic plan reached normal project admission")
	require.Equal(t, false, response["scope_complete"])
	require.Equal(t, false, response["terminal_without_dispatch"])
	require.NotContains(t, response["attempt"], "projects")
	var actual models.ReadyPlanAttempt
	require.NoError(t, p.db.GormDB.Take(&actual).Error)
	require.Len(t, actual.Projects, models.MaxPlanContextLockResources+1)
	require.Equal(t, "project-0000", *actual.ConflictingProject)
}

func TestRegisteredReadyCannotClaimAmbiguousSameSecond(t *testing.T) {
	p := newReadyPipeline(t)
	at := p.event.GetPullRequest().GetUpdatedAt().Time
	p.timeline = strings.TrimSuffix(p.timeline, "]") + "," + strings.TrimPrefix(readyPipelineTimeline(102, at), "[")
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	var attempts int64
	require.NoError(t, p.db.GormDB.Model(&models.ReadyPlanAttempt{}).Count(&attempts).Error)
	require.Zero(t, attempts)
	require.Zero(t, p.checks)
	require.Empty(t, p.ci.requested)
}

func TestRegisteredReadyIgnoresUnclaimedEarlierCycleOnSameHead(t *testing.T) {
	p := newReadyPipeline(t)
	oldAt := p.event.GetPullRequest().GetUpdatedAt().Time
	newAt := oldAt.Add(2 * time.Second)
	p.timeline = readyTimelineWithNewCycle(oldAt, newAt)
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	var attempts int64
	require.NoError(t, p.db.GormDB.Model(&models.ReadyPlanAttempt{}).Count(&attempts).Error)
	require.Zero(t, attempts)
	require.Zero(t, p.checks)
	require.Empty(t, p.ci.requested)

	p.event.PullRequest.UpdatedAt = &github.Timestamp{Time: newAt}
	p.deliver(t, "91dc7549-d77d-4418-8da1-bf930c76e2ba", true)
	current := p.read(t, 104, p.org.ExternalId, p.event.GetPullRequest().GetHead().GetSHA(), http.StatusOK)
	require.Equal(t, "batch_recorded", current["state"])
	require.Len(t, p.ci.requested, 2)
}

func TestRegisteredReadyRechecksOccurrenceBeforeTakingLocks(t *testing.T) {
	p := newReadyPipeline(t)
	oldAt := p.event.GetPullRequest().GetUpdatedAt().Time
	p.onFileRead = func() { p.timeline = readyTimelineWithNewCycle(oldAt, oldAt.Add(2*time.Second)) }
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	old := p.read(t, 101, p.org.ExternalId, p.event.GetPullRequest().GetHead().GetSHA(), http.StatusOK)
	require.Equal(t, "pending", old["state"])
	require.Equal(t, false, old["terminal_without_dispatch"])
	var locks int64
	require.NoError(t, p.db.GormDB.Model(&models.DiggerLock{}).Count(&locks).Error)
	require.Zero(t, locks)
	require.Zero(t, p.checks)
	require.Empty(t, p.ci.requested)
}

func TestRegisteredReadyKeepsBatchButDoesNotDispatchSupersededOccurrence(t *testing.T) {
	p := newReadyPipeline(t)
	oldAt := p.event.GetPullRequest().GetUpdatedAt().Time
	p.onCheckRun = func() { p.timeline = readyTimelineWithNewCycle(oldAt, oldAt.Add(2*time.Second)) }
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	old := p.read(t, 101, p.org.ExternalId, p.event.GetPullRequest().GetHead().GetSHA(), http.StatusOK)
	require.Equal(t, "batch_recorded", old["state"])
	require.Equal(t, false, old["terminal_without_dispatch"])
	require.Len(t, old["jobs"], 2)
	require.Empty(t, p.ci.requested)
}

func TestRegisteredReadyRollsBackAnUnattributedBatch(t *testing.T) {
	p := newReadyPipeline(t)
	head := p.event.GetPullRequest().GetHead().GetSHA()
	require.NoError(t, p.db.GormDB.Callback().Update().Before("gorm:update").Register("test:ready_attach_interruption", func(tx *gorm.DB) {
		updates, ok := tx.Statement.Dest.(map[string]any)
		if _, attach := updates["batch_id"]; tx.Statement.Table == "ready_plan_attempts" && ok && attach {
			_ = tx.AddError(errors.New("interrupt Ready batch attachment"))
		}
	}))
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	pending := p.read(t, 101, p.org.ExternalId, head, http.StatusOK)
	require.Equal(t, "pending", pending["state"])
	require.NotContains(t, pending["attempt"], "batch_id")
	var batches int64
	require.NoError(t, p.db.GormDB.Model(&models.DiggerBatch{}).Count(&batches).Error)
	require.Zero(t, batches)
	require.Empty(t, p.ci.requested)
}

func TestRegisteredReadyKeepsItsPartialBatchAcrossRedelivery(t *testing.T) {
	p := newReadyPipeline(t)
	head := p.event.GetPullRequest().GetHead().GetSHA()
	jobs := 0
	require.NoError(t, p.db.GormDB.Callback().Create().Before("gorm:create").Register("test:ready_job_interruption", func(tx *gorm.DB) {
		if tx.Statement.Table == "digger_jobs" {
			jobs++
			if jobs == 2 {
				_ = tx.AddError(errors.New("interrupt second Ready job"))
			}
		}
	}))
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	pending := p.read(t, 101, p.org.ExternalId, head, http.StatusOK)
	require.Equal(t, "pending", pending["state"])
	require.Equal(t, false, pending["terminal_without_dispatch"])
	require.Len(t, pending["jobs"], 1)
	var batch models.DiggerBatch
	require.NoError(t, p.db.GormDB.Take(&batch).Error)
	require.Equal(t, batch.ID.String(), pending["attempt"].(map[string]any)["batch_id"])
	require.Empty(t, p.ci.requested)
	p.deliver(t, "91dc7549-d77d-4418-8da1-bf930c76e2ba", true)
	require.Equal(t, pending, p.read(t, 101, p.org.ExternalId, head, http.StatusOK))
	require.Equal(t, 2, jobs)
	require.Empty(t, p.ci.requested)

	var before models.DiggerJob
	require.NoError(t, p.db.GormDB.Where("batch_id = ?", batch.ID.String()).Take(&before).Error)
	checkID := "147008217587"
	require.NoError(t, p.db.GormDB.Model(&before).Updates(map[string]any{
		"check_run_id": checkID, "workflow_run_id": int64(47927988604), "workflow_run_attempt": int64(1),
	}).Error)
	require.NoError(t, p.db.GormDB.Delete(&before).Error)
	retained := p.read(t, 101, p.org.ExternalId, head, http.StatusOK)
	require.Equal(t, true, retained["jobs_complete"])
	require.Contains(t, retained["jobs"], map[string]any{
		"batch_id": batch.ID.String(), "job_id": before.DiggerJobID, "project": before.ProjectName,
		"status": float64(before.Status), "deleted": true, "workflow_run_id": float64(47927988604),
		"workflow_run_attempt": float64(1), "project_check_id": float64(147008217587),
	})
}

func readyTimelineWithNewCycle(oldAt, newAt time.Time) string {
	return fmt.Sprintf(`[
		{"id":101,"event":"ready_for_review","created_at":%q,"actor":{"id":17}},
		{"id":103,"event":"convert_to_draft","created_at":%q,"actor":{"id":17}},
		{"id":104,"event":"ready_for_review","created_at":%q,"actor":{"id":17}}]`,
		oldAt.Format(time.RFC3339), oldAt.Add(time.Second).Format(time.RFC3339), newAt.Format(time.RFC3339))
}

func TestInstallHistoricalDrainRequiresBothVerifiedBoundaries(t *testing.T) {
	p := newReadyPipeline(t)
	drainedAt := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	valid := models.ReadyHistoricalDrain{RepositoryID: 71, FullName: p.repo.RepoFullName,
		AppID: 1, InstallationID: 23, DrainedAt: drainedAt, ClosedBefore: drainedAt.Add(-time.Second),
		WriterRevision: strings.Repeat("a", 40), SHA256: strings.Repeat("d", 64)}
	install := func(drain models.ReadyHistoricalDrain) error {
		value, err := json.Marshal(drain)
		require.NoError(t, err)
		t.Setenv(readyHistoricalDrainEnv, string(value))
		return InstallReadyHistoricalDrain(t.Context())
	}
	for _, boundaries := range [][2]time.Time{
		{time.Time{}, valid.DrainedAt},
		{valid.ClosedBefore, time.Time{}},
		{valid.DrainedAt.Add(time.Second), valid.DrainedAt},
		{valid.ClosedBefore.Add(time.Millisecond), valid.DrainedAt},
		{valid.ClosedBefore, valid.DrainedAt.Add(time.Millisecond)},
	} {
		invalid := valid
		invalid.ClosedBefore, invalid.DrainedAt = boundaries[0], boundaries[1]
		require.Error(t, install(invalid))
	}
	require.NoError(t, install(valid))
	changed := valid
	changed.ClosedBefore = valid.DrainedAt
	require.Error(t, install(changed), "an otherwise valid boundary cannot replace the verified one")
	changed = valid
	changed.DrainedAt = valid.DrainedAt.Add(time.Second)
	require.Error(t, install(changed), "the recorded drain is immutable too")
}

func TestRegisteredHistoricalOnlyKeepsOpenReadyOnLegacyPath(t *testing.T) {
	for _, test := range []struct {
		name        string
		closeOffset time.Duration
		otherRepo   bool
	}{
		{"fresh", -time.Second, false},
		{"at_close_boundary", 0, false},
		{"delayed_before_close_boundary", time.Second, false},
		{"unattested_repository", time.Second, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := newReadyPipeline(t)
			t.Setenv(readyPlanCutoverEnv, "")
			legacy := &recordingCI{}
			p.controller.CiBackendProvider = legacy
			readyAt := p.event.GetPullRequest().GetUpdatedAt().Time
			drain := models.ReadyHistoricalDrain{RepositoryID: 71, FullName: p.repo.RepoFullName,
				AppID: 1, InstallationID: 23, ClosedBefore: readyAt.Add(test.closeOffset), DrainedAt: readyAt.Add(2 * time.Second), WriterRevision: strings.Repeat("a", 40), SHA256: strings.Repeat("d", 64)}
			if test.otherRepo {
				drain.RepositoryID, drain.FullName = 72, "owner/different-repo"
			}
			require.NoError(t, p.db.InstallReadyHistoricalDrain(t.Context(), drain))
			original := p.timeline
			p.timeline = "{unavailable before legacy admission"
			p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
			require.Len(t, legacy.runs, 2, "both independent projects dispatch through legacy without a timeline read")
			p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
			require.Len(t, legacy.runs, 2, "the existing same-head check still suppresses duplication")
			var attempts int64
			require.NoError(t, p.db.GormDB.Model(&models.ReadyPlanAttempt{}).Count(&attempts).Error)
			require.Zero(t, attempts)
			p.timeline = original
			read := p.read(t, 101, p.org.ExternalId, p.event.GetPullRequest().GetHead().GetSHA(), http.StatusOK)
			require.Equal(t, "historical_unsupported", read["state"])
			require.Equal(t, "historical_only", read["protocol_mode"])
			require.NotContains(t, read, "cutover_at")
		})
	}
}

func TestRegisteredHistoricalReadyReportsPriorWorkWithoutAttribution(t *testing.T) {
	// These GitHub coordinates come from the archived #3384 incident. The test
	// signs a local delivery and seeds independent work in disposable storage.
	const fullName = "neverendingsupport/infra-terraform"
	const oldHead = "6cd2de444496e57ba52b2b7074cb511e20e85a19"
	const mergedHead = "674e888adef90fdd5a8049efabe369bbdd5e8084"
	const mergeCommit = "38bfec56c13acf2a940881d776dd8807bdce85d3"
	const eventID = 38487946077
	cutover := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	t.Setenv(readyPlanCutoverEnv, "")
	t.Setenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS", "0")
	db, org, repo := commandPipelineDBFor(t, fullName, 23)
	require.NoError(t, db.GormDB.Model(&repo).Updates(map[string]any{
		"github_app_id": int64(1), "github_app_installation_id": int64(23),
	}).Error)
	require.NoError(t, db.GormDB.AutoMigrate(&models.ReadyPlanAttempt{}, &models.DiggerLock{}))
	p := &readyPipeline{db: db, org: org, repo: repo, ci: &readyPipelineCI{}}
	raw := fmt.Sprintf(`{"action":"ready_for_review","number":3384,
		"pull_request":{"id":5306988404,"number":3384,"state":"open","draft":false,"updated_at":"2026-12-07T13:14:51Z",
			"head":{"ref":"old-fixture","sha":%q},"base":{"ref":"main","sha":%q,"repo":{"id":954216504}}},
		"repository":{"id":954216504,"name":"infra-terraform","full_name":%q,"default_branch":"main","clone_url":"file:///nonexistent-ready-fixture","owner":{"login":"neverendingsupport"}},
		"installation":{"id":23},"sender":{"id":241506679,"login":"infrabot[bot]"}}`, oldHead, strings.Repeat("b", 40), fullName)
	require.NoError(t, json.Unmarshal([]byte(raw), &p.event))
	currentHead := mergedHead
	closedAt := "2026-12-07T22:16:58Z"
	reads, legacyReports := 0, 0
	transport := commandOriginTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/issues/3384/comments") {
			legacyReports++
			return &http.Response{StatusCode: http.StatusCreated, Header: http.Header{"Content-Type": {"application/json"}},
				Body: io.NopCloser(strings.NewReader(`{"id":9000}`)), Request: r}, nil
		}
		if r.Method != http.MethodGet {
			return nil, fmt.Errorf("unexpected historical GitHub write: %s", r.URL.Path)
		}
		reads++
		body := fmt.Sprintf(`{"id":954216504,"full_name":%q}`, fullName)
		switch {
		case strings.HasSuffix(r.URL.Path, "/issues/3384/timeline"):
			body = fmt.Sprintf(`[{"id":%d,"event":"ready_for_review","created_at":"2026-12-07T13:14:51Z","actor":{"id":241506679}}]`, eventID)
		case strings.HasSuffix(r.URL.Path, "/pulls/3384"):
			body = fmt.Sprintf(`{"id":5306988404,"number":3384,"state":"closed","merged":true,
				"merged_at":%q,"closed_at":%q,"merge_commit_sha":%q,
				"head":{"ref":"rebased-fixture","sha":%q},"base":{"ref":"main","repo":{"id":954216504}}}`, closedAt, closedAt, mergeCommit, currentHead)
		case r.URL.Path != "/repos/"+fullName:
			return nil, fmt.Errorf("unexpected historical GitHub read: %s", r.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})
	p.controller = DiggerController{GithubClientProvider: webhookCredentialsProvider{
		DiggerGithubClientMockProvider: utils.DiggerGithubClientMockProvider{MockedHTTPClient: &http.Client{Transport: transport}},
		webhookSecret:                  "ready-pipeline-test",
	}, CiBackendProvider: p.ci}

	refusal := p.read(t, eventID, org.ExternalId, oldHead, http.StatusOK)
	require.Equal(t, "historical_unsupported", refusal["state"])
	require.Equal(t, false, refusal["terminal_without_dispatch"])
	drain := models.ReadyHistoricalDrain{RepositoryID: 954216504, FullName: fullName, AppID: 1, InstallationID: 23,
		DrainedAt: cutover, ClosedBefore: cutover.Add(-10 * time.Second), WriterRevision: strings.Repeat("a", 40), SHA256: strings.Repeat("d", 64)}
	attestation, err := json.Marshal(drain)
	require.NoError(t, err)
	t.Setenv(readyHistoricalDrainEnv, string(attestation))
	require.NoError(t, InstallReadyHistoricalDrain(t.Context()))
	t.Setenv(readyHistoricalDrainEnv, "")
	batch := models.DiggerBatch{ID: uuid.New(), DiggerBatchID: "rebased", RepoFullName: fullName, PrNumber: 3384,
		CommitSha: mergedHead, VCS: models.DiggerVCSGithub, GithubInstallationId: 23, BatchType: scheduler.DiggerCommandPlan}
	require.NoError(t, db.GormDB.Create(&batch).Error)
	batchID := batch.ID.String()
	require.NoError(t, db.GormDB.Create(&models.DiggerJob{DiggerJobID: "rebased-job", BatchID: &batchID, ProjectName: "github-access"}).Error)
	lock, err := db.CreateDiggerLock(locking.ProjectLockResource(fullName, "github-access"), 3384, org.ID)
	require.NoError(t, err)

	before := reads
	p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
	require.Equal(t, before+1, reads, "the historical-only writer verifies the closed source before it can report, lock, or queue")
	require.Zero(t, legacyReports)
	fenced := p.read(t, eventID, org.ExternalId, oldHead, http.StatusOK)
	require.Equal(t, "historical_closed_head_fenced", fenced["state"])
	require.Equal(t, "historical_only", fenced["protocol_mode"])
	require.NotContains(t, fenced, "cutover_at")
	require.Equal(t, false, fenced["terminal_without_dispatch"])
	historical := fenced["historical"].(map[string]any)
	require.Equal(t, true, historical["future_delivery_fenced"])
	require.Equal(t, "unknown", historical["prior_execution"])
	require.Equal(t, float64(241506679), historical["sender_id"])
	require.Equal(t, mergedHead, historical["merged_head_sha"])
	require.Equal(t, drain.DrainedAt.Format(time.RFC3339), historical["drained_at"])
	require.Equal(t, drain.ClosedBefore.Format(time.RFC3339), historical["closed_before"])
	require.Equal(t, drain.WriterRevision, historical["writer_revision"])
	work := historical["observed_work"].(map[string]any)
	require.Len(t, work["batches"], 1)
	require.Len(t, work["jobs"], 1)
	require.Equal(t, []any{map[string]any{"row_id": float64(lock.ID), "resource": lock.Resource}}, work["project_locks"])
	var attempts int64
	require.NoError(t, db.GormDB.Model(&models.ReadyPlanAttempt{}).Count(&attempts).Error)
	require.Zero(t, attempts, "the old delivery has no invented terminal receipt")
	require.Empty(t, p.ci.requested)

	// An older Ready may have been admitted on another worker if the PR
	// closes during overlap. The completed fleet drain alone cannot qualify it.
	t.Setenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG", "1")
	for _, closure := range []time.Time{
		drain.ClosedBefore,
		drain.ClosedBefore.Add(time.Second),
		drain.DrainedAt,
		drain.DrainedAt.Add(time.Second),
	} {
		closedAt = closure.Format(time.RFC3339)
		unsupported := p.read(t, eventID, org.ExternalId, oldHead, http.StatusOK)
		require.Equal(t, "historical_unsupported", unsupported["state"], closedAt)
		require.NotContains(t, unsupported, "historical")
		reports := legacyReports
		p.deliver(t, "781ceb77-193a-4c1c-88bf-594f5be06ad3", true)
		require.Equal(t, reports+1, legacyReports, "the historical guard leaves a closure outside its scope on the legacy path")
	}
	closedAt = "2026-12-07T22:16:58Z"
	currentHead = oldHead
	require.Equal(t, "historical_unsupported", p.read(t, eventID, org.ExternalId, oldHead, http.StatusOK)["state"])
}
