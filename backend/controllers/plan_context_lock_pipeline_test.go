package controllers

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/locking"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/go-github/v61/github"
	"github.com/stretchr/testify/require"
)

func TestPlanContextObservesLocksBeforeJobCreation(t *testing.T) {
	db := CommandPostgresDB(t)
	previous := models.DB
	models.DB = db
	t.Cleanup(func() { models.DB = previous })
	t.Setenv("DIGGER_CONFIG_REPO_CACHE_ENABLED", "0")
	t.Setenv("DIGGER_DUPLICATE_COMMAND_WINDOW", "0")

	var event github.IssueCommentEvent
	require.NoError(t, json.Unmarshal([]byte(issueCommentPayload), &event))
	config := "pr_locks: true\nprojects:\n- name: dev\n  dir: dev\n  workflow: default\n"
	clone, head := commandPipelineCheckout(t, config)
	event.Repo.CloneURL = github.String(clone)
	prNumber := event.GetIssue().GetNumber()
	org := models.Organisation{Name: "lock-control", ExternalId: "lock-control", ExternalSource: "test"}
	require.NoError(t, db.GormDB.Create(&org).Error)
	repo := models.Repo{Name: "lock-control", RepoFullName: event.GetRepo().GetFullName(), OrganisationID: org.ID,
		GithubAppId: 1, GithubAppInstallationId: event.GetInstallation().GetID()}
	require.NoError(t, db.GormDB.Create(&repo).Error)
	_, err := db.CreateGithubInstallationLink(&org, repo.GithubAppInstallationId)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(repo.GithubAppInstallationId, repo.GithubAppId, "owner", 1, repo.RepoFullName)
	require.NoError(t, err)
	binding, err := db.PlanContextBinding(t.Context(), org.ExternalId, org.ExternalSource, repo.ID)
	require.NoError(t, err)

	atCheck, release := make(chan struct{}), make(chan struct{})
	var checks atomic.Int64
	released := false
	t.Cleanup(func() {
		if !released {
			close(release)
		}
		waitRejectionWebhook(t)
	})
	transport := commandOriginTransport(func(r *http.Request) (*http.Response, error) {
		path := r.URL.Path
		status, body := 200, "{}"
		switch {
		case strings.HasSuffix(path, "/pulls/2"):
			body = fmt.Sprintf(`{"number":2,"state":"open","merged":false,"head":{"ref":"feature","sha":%q},"base":{"ref":"main","sha":"base","repo":{"id":%d,"full_name":%q}}}`, head, event.GetRepo().GetID(), event.GetRepo().GetFullName())
		case strings.HasSuffix(path, "/pulls/2/files"):
			body = `[{"filename":"dev/main.tf"}]`
		case strings.HasSuffix(path, "/issues/2"):
			body = `{"number":2,"pull_request":{"url":"https://fixture.invalid/pulls/2"}}`
		case strings.HasSuffix(path, "/pulls/2/merge"):
			status = 404
		case strings.HasSuffix(path, "/contents/digger.yml"):
			body = fmt.Sprintf(`{"type":"file","encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString([]byte(config)))
		case strings.Contains(path, "/collaborators/") && strings.HasSuffix(path, "/permission"):
			body = `{"permission":"write"}`
		case strings.HasSuffix(path, "/reviews"), strings.HasSuffix(path, "/teams"):
			body = "[]"
		case strings.HasSuffix(path, "/comments"), strings.Contains(path, "/issues/comments/"):
			body = `{"id":9000,"html_url":"https://github.com/example/repo/issues/2#issuecomment-9000"}`
		case strings.HasSuffix(path, "/check-runs"):
			if checks.Add(1) == 1 {
				close(atCheck)
				select {
				case <-release:
				case <-time.After(10 * time.Second):
					return nil, fmt.Errorf("timed out waiting for pre-batch read")
				}
			}
			body = fmt.Sprintf(`{"id":%d}`, 1000+checks.Load())
		case strings.Contains(path, "/check-runs/"):
			body = `{"id":1001,"name":"dev/plan","output":{}}`
		case strings.HasSuffix(path, "/reactions"), strings.Contains(path, "/compare/"):
		default:
			return nil, fmt.Errorf("unexpected GitHub request %s %s", r.Method, path)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})
	provider := webhookCredentialsProvider{
		DiggerGithubClientMockProvider: utils.DiggerGithubClientMockProvider{MockedHTTPClient: &http.Client{Transport: transport}},
		webhookSecret:                  "fixture-secret",
	}
	ci := &recordingCI{}
	controller := DiggerController{GithubClientProvider: provider, CiBackendProvider: ci}
	deliver := func(command string) {
		event.Comment.ID = github.Int64(event.Comment.GetID() + 1)
		event.Comment.Body = github.String(command)
		sendRejectionWebhook(t, provider.webhookSecret, controller, "issue_comment", "1", &event)
	}
	observe := func() models.PlanContextLock {
		locks, err := db.PlanContextLocks(t.Context(), org.ExternalId, org.ExternalSource, binding, []string{"dev"})
		require.NoError(t, err)
		require.Len(t, locks, 1)
		require.Equal(t, locking.ProjectLockResource(repo.RepoFullName, "dev"), locks[0].Resource)
		return locks[0]
	}
	assertHeld := func(lock models.PlanContextLock) {
		require.Equal(t, "held", lock.State)
		require.Len(t, lock.Owners, 1)
		require.Positive(t, lock.Owners[0].RowID)
		require.Equal(t, prNumber, lock.Owners[0].PRNumber)
	}
	assertNoJobs := func() {
		for _, table := range []string{"digger_batches", "digger_jobs", "batch_command_origins", "job_tokens"} {
			var count int64
			require.NoError(t, db.GormDB.Table(table).Count(&count).Error)
			require.Zero(t, count, table)
		}
	}

	deliver("digger lock -p dev")
	waitRejectionWebhook(t)
	manual := observe()
	assertHeld(manual)
	assertNoJobs()
	require.Zero(t, checks.Load())
	require.Empty(t, ci.runs)

	deliver("digger unlock -p dev")
	waitRejectionWebhook(t)
	require.Equal(t, "unlocked", observe().State)
	originalUnlock := event.Comment.GetID()
	deliver("digger lock -p dev")
	waitRejectionWebhook(t)
	reacquired := observe()
	assertHeld(reacquired)
	require.NotEqual(t, manual.Owners[0].RowID, reacquired.Owners[0].RowID)
	event.Comment.ID = github.Int64(originalUnlock)
	event.Comment.Body = github.String("digger unlock -p dev")
	sendRejectionWebhook(t, provider.webhookSecret, controller, "issue_comment", "1", &event)
	waitRejectionWebhook(t)
	require.Equal(t, reacquired, observe(), "same manual delivery can't release a replacement row held by the same PR")
	event.Comment.ID = github.Int64(originalUnlock + 10)
	for _, command := range []string{"digger unlock garbage", "digger unlock --layer -2", "digger unlock -p ''"} {
		deliver(command)
		waitRejectionWebhook(t)
		require.Equal(t, reacquired, observe(), command)
	}
	deliver("digger unlock -p dev")
	waitRejectionWebhook(t)
	require.Equal(t, "unlocked", observe().State)

	deliver("digger plan -p dev")
	select {
	case <-atCheck:
	case <-time.After(5 * time.Second):
		t.Fatal("plan never attempted to publish its first check")
	}
	pending := observe()
	assertHeld(pending)
	require.NotEqual(t, manual.Owners[0].RowID, pending.Owners[0].RowID)
	assertNoJobs()

	// The signed plan holds its PR session after taking the project lock but
	// before a batch exists. The normal unlock must wait across this window.
	deliver("digger unlock -p dev")
	contender, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, _, err = db.AcquirePRWorkFence(contender, org.ID, repo.RepoFullName, prNumber)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, pending, observe())
	assertNoJobs()
	close(release)
	released = true
	waitRejectionWebhook(t)
	require.Len(t, ci.runs, 1)
	require.Equal(t, pending, observe(), "unlock retained the now-accepted executable plan")

	var batch models.DiggerBatch
	require.NoError(t, db.GormDB.First(&batch).Error)
	require.NoError(t, db.GormDB.Model(&batch).Update("status", scheduler.BatchJobSucceeded).Error)
	require.Equal(t, pending, observe(), "completing a plan leaves its PR lock visible")
}
