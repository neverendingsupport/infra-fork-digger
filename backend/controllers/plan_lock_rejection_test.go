package controllers

import (
	"context"
	"crypto/sha256"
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
	ghci "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/locking"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/go-github/v61/github"
	"github.com/stretchr/testify/require"
)

func TestPlanLockRejectionSignedWebhookAndGET(t *testing.T) {

	db := CommandPostgresDB(t)
	previous := models.DB
	models.DB = db
	t.Cleanup(func() { models.DB = previous })
	t.Setenv("DIGGER_CONFIG_REPO_CACHE_ENABLED", "0")
	t.Setenv("DIGGER_DUPLICATE_COMMAND_WINDOW", "0")
	t.Setenv("DIGGER_INTERNAL_SECRET", "internal-test")
	var event github.IssueCommentEvent
	require.NoError(t, json.Unmarshal([]byte(issueCommentPayload), &event))
	event.Repo.ID = github.Int64(6789)
	event.Repo.Name = github.String("infra")
	event.Repo.Owner.Login = github.String("example")
	event.Repo.FullName = github.String("example/infra")
	event.Comment.ID = github.Int64(123456)
	event.Installation.ID = github.Int64(789)
	config := "pr_locks: true\nprojects:\n- name: a\n  dir: dev\n  workflow: default\n- name: b\n  dir: dev\n  workflow: default\n"
	clone, head := commandPipelineCheckout(t, config)
	event.Repo.CloneURL = github.String(clone)
	stamp := github.Timestamp{Time: time.Now().UTC().Add(time.Second).Truncate(time.Second)}
	event.Comment.CreatedAt = &stamp
	event.Comment.UpdatedAt = &stamp
	event.Comment.Body = github.String("digger plan\n")
	org := models.Organisation{Name: "plans", ExternalId: "plans", ExternalSource: "fixture"}
	require.NoError(t, db.GormDB.Create(&org).Error)
	repo := models.Repo{Name: "plans", RepoFullName: event.Repo.GetFullName(), OrganisationID: org.ID, GithubAppId: 1, GithubAppInstallationId: event.Installation.GetID()}
	require.NoError(t, db.GormDB.Create(&repo).Error)
	_, err := db.CreateGithubInstallationLink(&org, repo.GithubAppInstallationId)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(repo.GithubAppInstallationId, 1, "owner", 1, repo.RepoFullName)
	require.NoError(t, err)
	var checks, lockReplies, unknownLockReplies, closedOwnerReads, foreignOwnerReads atomic.Int64
	ownerState := "open"
	var mismatchHeadAfterConflict atomic.Bool
	var moveHeadOnVerification, wrongOwnerRepo, failOwnerRead, failRequesterVerification bool
	var verificationDeadline, holderDeadline atomic.Bool
	transport := commandOriginTransport(func(r *http.Request) (*http.Response, error) {

		path := r.URL.Path
		body := "{}"
		status := 200
		pr := func(number int, state string) string {
			return fmt.Sprintf(`{"number":%d,"merged":false,"state":%q,"head":{"ref":"feature","sha":%q},"base":{"ref":"main","sha":"base","repo":{"id":%d,"full_name":%q}}}`, number, state, head, event.Repo.GetID(), repo.RepoFullName)
		}
		switch {
		case strings.HasSuffix(path, "/pulls/2"):
			body = pr(2, "open")
			if failRequesterVerification && mismatchHeadAfterConflict.Load() {
				_, bounded := r.Context().Deadline()
				verificationDeadline.Store(bounded)
				status = 503
			}
			if mismatchHeadAfterConflict.Load() {
				body = strings.Replace(body, head, strings.Repeat("e", 40), 1)
			}
		case strings.HasSuffix(path, "/pulls/3"):
			closedOwnerReads.Add(1)
			body = pr(3, "closed")
		case strings.HasSuffix(path, "/pulls/4"):
			foreignOwnerReads.Add(1)
			_, bounded := r.Context().Deadline()
			holderDeadline.Store(bounded)
			body = pr(4, ownerState)
			if wrongOwnerRepo {
				body = strings.Replace(body, repo.RepoFullName, "other/repo", 1)
			}
			if moveHeadOnVerification || failRequesterVerification {
				mismatchHeadAfterConflict.Store(true)
			}
			if failOwnerRead {
				status = 503
			}
		case strings.HasSuffix(path, "/pulls/2/files"):
			body = `[{"filename":"dev/main.tf"}]`
		case strings.HasSuffix(path, "/pulls/2/merge"):
			status = 404
		case strings.HasSuffix(path, "/contents/digger.yml"):
			body = fmt.Sprintf(`{"type":"file","encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString([]byte(config)))
		case strings.HasSuffix(path, "/teams"), strings.HasSuffix(path, "/reviews"):
			body = "[]"
		case strings.HasSuffix(path, "/issues/2"):
			body = `{"number":2,"pull_request":{"url":"https://fixture.invalid/pulls/2"}}`
		case strings.HasSuffix(path, "/comments"):
			if r.Body != nil {
				data, _ := io.ReadAll(r.Body)
				if strings.Contains(string(data), "Couldn't check project locks") {
					unknownLockReplies.Add(1)
				}
				if strings.Contains(string(data), "locked by another PR") {
					lockReplies.Add(1)
					status = 503
				}
			}
			body = `{"id":9000,"html_url":"https://github.com/example/repo/issues/2#issuecomment-9000"}`
		case strings.Contains(path, "/issues/comments/"):
			data, _ := io.ReadAll(r.Body)
			if strings.Contains(string(data), "Couldn't check project locks") {
				unknownLockReplies.Add(1)
			}
			if strings.Contains(string(data), "locked by another PR") {
				lockReplies.Add(1)
				status = 503
			}
			body = `{"id":9000}`
		case strings.HasSuffix(path, "/check-runs"):
			body = fmt.Sprintf(`{"id":%d}`, 1000+checks.Add(1))
		case strings.Contains(path, "/check-runs/"):
			body = `{"id":1001,"name":"b/plan","output":{}}`
		case strings.HasSuffix(path, "/reactions"), strings.Contains(path, "/compare/"):
		default:
			return nil, fmt.Errorf("unexpected GitHub request %s %s", r.Method, path)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})
	provider := webhookCredentialsProvider{DiggerGithubClientMockProvider: utils.DiggerGithubClientMockProvider{MockedHTTPClient: &http.Client{Transport: transport}}, webhookSecret: "fixture-secret"}
	ci := &commandOriginCI{orgID: org.ID, event: &event, projects: 1}
	send := func(kind, app string, payload any) {
		controller := DiggerController{GithubClientProvider: provider, CiBackendProvider: ci}
		sendRejectionWebhook(t, provider.webhookSecret, controller, kind, app, payload)
	}
	deliver := func() { send("issue_comment", "1", &event); waitRejectionWebhook(t) }
	query := func(id int64, version int) map[string]json.RawMessage {
		q := fmt.Sprintf("source_comment_id=%d&pr_number=2", id)
		if version > 0 {
			q += fmt.Sprintf("&command_rejection_version=%d", version)
		}
		return getRejectionEvidence(t, &repo, &org, q, 200)
	}
	t.Run("retired merged source redelivery", func(t *testing.T) {
		// This fixture uses the normal signed ingress, configuration and job
		// construction. Only the external GitHub and workflow calls are simulated.
		original := event.Comment
		historical := *original
		historical.Body = github.String(historicalPlanTestBody)
		historical.ID = github.Int64(original.GetID() + 200)
		old := github.Timestamp{Time: stamp.Add(-time.Hour)}
		historical.CreatedAt, historical.UpdatedAt = &old, &old
		event.Comment = &historical
		defer func() { event.Comment = original }()
		binding, err := db.PlanContextBinding(t.Context(), org.ExternalId, org.ExternalSource, repo.ID)
		require.NoError(t, err)
		_, err = db.RetireMergedPlan(t.Context(), org.ExternalId, org.ExternalSource, binding, models.MergedPlanRetirement{
			MergedPlanSource: models.MergedPlanSource{RepositoryID: event.Repo.GetID(), AppID: 1, InstallationID: event.Installation.GetID(),
				BodySHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(historical.GetBody()))), SourceCreatedAt: old.Time},
			RepoFullName: repo.RepoFullName, PRNumber: 2, SourceCommentID: historical.GetID(), MergedHeadSHA: head, MergeCommitSHA: head,
		}, "fixture")
		require.NoError(t, err)
		deliver()
		require.Zero(t, checks.Load())
		require.Zero(t, ci.attempts)
		for _, model := range []any{&models.DiggerLock{}, &models.DiggerJob{}, &models.DiggerBatch{}} {
			var count int64
			require.NoError(t, db.GormDB.Model(model).Count(&count).Error)
			require.Zero(t, count)
		}
	})
	_, err = db.CreateDiggerLock(repo.RepoFullName+"#a", 3, org.ID)
	require.NoError(t, err)
	_, err = db.CreateDiggerLock(repo.RepoFullName+"#b", 4, org.ID)
	require.NoError(t, err)
	orig := event.Comment.GetID()
	auto := github.PullRequestEvent{Action: github.String("synchronize"), Repo: event.Repo, Sender: event.Sender, Installation: event.Installation,
		Number: github.Int(2), PullRequest: &github.PullRequest{ID: github.Int64(900), Number: github.Int(2), Head: &github.PullRequestBranch{SHA: github.String(head), Ref: github.String("feature")}, Base: &github.PullRequestBranch{Ref: github.String("main")}, User: event.Sender}}
	send("pull_request", "1", &auto)
	waitRejectionWebhook(t)
	require.Positive(t, lockReplies.Load(), "automatic PR event reached the same rejection")
	require.JSONEq(t, "null", string(query(orig, 2)["command_rejection"]))
	deliver()
	require.JSONEq(t, "null", string(query(orig, 2)["command_rejection"]),
		"a closed holder without stopped-work evidence remains held and is not an open-holder rejection")
	heldByClosed, err := db.GetDiggerLock(repo.RepoFullName + "#a")
	require.NoError(t, err)
	require.Equal(t, 3, heldByClosed.LockId)
	require.NoError(t, db.DeleteAllLocksAcquiredByPR(3, repo.RepoFullName, org.ID))

	send("issue_comment", "1", &event)
	send("issue_comment", "1", &event)
	waitRejectionWebhook(t)
	expected := fmt.Sprintf(`{"version":2,"kind":"rejected_before_dispatch","reason":"project_locked","dispatch_fenced":true,"command":"plan","repository_id":%d,"repo_full_name":%q,"pr_number":2,"source_comment_id":%d,"body_sha256":"%x","commit_sha":%q,"app_id":1,"installation_id":%d,"project":"b","lock_holder_pr":4,"proposed_job_count":2,"source_created_at":%q}`, event.Repo.GetID(), repo.RepoFullName, orig, sha256.Sum256([]byte(event.Comment.GetBody())), head, event.Installation.GetID(), stamp.Time.Format(time.RFC3339))
	evidence := query(orig, 2)
	require.JSONEq(t, expected, string(evidence["command_rejection"]))
	require.JSONEq(t, `{"version":1,"complete":true,"batches":[]}`, string(evidence["command_provenance"]))
	require.JSONEq(t, "null", string(query(orig, 1)["command_rejection"]))
	require.NotContains(t, query(orig, 0), "command_rejection")
	require.Positive(t, closedOwnerReads.Load())
	require.Positive(t, foreignOwnerReads.Load())
	_, err = db.GetDiggerLock(repo.RepoFullName + "#a")
	require.Error(t, err, "open-holder rejection rolls back other changes in the same request")
	require.Zero(t, checks.Load())
	require.Zero(t, ci.attempts)
	var jobs int64
	require.NoError(t, db.GormDB.Model(&models.DiggerJob{}).Count(&jobs).Error)
	require.Zero(t, jobs)

	// A scoped plan names the project and has only one proposed job.
	event.Comment.ID = github.Int64(orig + 1)
	event.Comment.Body = github.String("digger plan -p b")
	deliver()
	var scoped models.CommandRejection
	require.NoError(t, json.Unmarshal(query(orig+1, 2)["command_rejection"], &scoped))
	require.Equal(t, "b", scoped.Project)
	require.Equal(t, 1, scoped.ProposedJobCount)

	for i, modify := range []func() string{
		func() string { event.Action = github.String("edited"); return "1" },
		func() string { event.Comment.UpdatedAt = &github.Timestamp{Time: stamp.Add(time.Minute)}; return "1" },
		func() string {
			event.Comment.CreatedAt = &github.Timestamp{Time: stamp.Add(-time.Hour)}
			event.Comment.UpdatedAt = event.Comment.CreatedAt
			return "1"
		},
		func() string { event.Comment.CreatedAt = nil; return "1" },
		func() string { ownerState = ""; return "1" },
		func() string { moveHeadOnVerification = true; return "1" },
		func() string { wrongOwnerRepo = true; return "1" },
		func() string { failOwnerRead = true; return "1" },
		func() string { event.Sender.Type = github.String("Bot"); return "1" },
		func() string { return "99" },
	} {
		event.Action = github.String("created")
		event.Comment.CreatedAt = &stamp
		event.Comment.UpdatedAt = &stamp
		ownerState = "open"
		event.Sender.Type = github.String("User")
		wrongOwnerRepo, moveHeadOnVerification, failOwnerRead = false, false, false
		mismatchHeadAfterConflict.Store(false)
		event.Comment.ID = github.Int64(orig + 10 + int64(i))
		app := modify()
		send("issue_comment", app, &event)
		waitRejectionWebhook(t)
		require.JSONEq(t, "null", string(query(event.Comment.GetID(), 2)["command_rejection"]))
	}
	// A verified holder still gets its normal reply if the subsequent lookup
	// of the requesting PR fails. The receipt and all project writes roll back.
	event.Comment.ID = github.Int64(orig + 45)
	failRequesterVerification = true
	repliesBefore, ownerReadsBefore := lockReplies.Load(), foreignOwnerReads.Load()
	deliver()
	require.Greater(t, lockReplies.Load(), repliesBefore, "preserve the normal lock conflict reply")
	require.Equal(t, ownerReadsBefore+1, foreignOwnerReads.Load(), "reuse the lock check's holder snapshot")
	require.True(t, holderDeadline.Load())
	require.True(t, verificationDeadline.Load())
	require.JSONEq(t, "null", string(query(orig+45, 2)["command_rejection"]))
	require.Zero(t, ci.attempts)
	require.Zero(t, checks.Load())
	failRequesterVerification = false
	mismatchHeadAfterConflict.Store(false)

	// An error inserting an otherwise eligible receipt must abort the transaction.
	event.Comment.ID = github.Int64(orig + 46)
	require.NoError(t, db.GormDB.Exec(fmt.Sprintf("ALTER TABLE command_decisions ADD CHECK (source_comment_id <> %d)", event.Comment.GetID())).Error)
	unknownBefore := unknownLockReplies.Load()
	repliesBefore = lockReplies.Load()
	deliver()
	require.Greater(t, unknownLockReplies.Load(), unknownBefore)
	require.Equal(t, repliesBefore, lockReplies.Load())
	require.JSONEq(t, "null", string(query(orig+46, 2)["command_rejection"]))
	require.Zero(t, ci.attempts)
	require.Zero(t, checks.Load())
	held, err := db.GetDiggerLock(repo.RepoFullName + "#b")
	require.NoError(t, err)
	require.Equal(t, 4, held.LockId)

	// A duplicated database lock row leaves the actual holder ambiguous.
	duplicate, err := db.CreateDiggerLock(repo.RepoFullName+"#b", 4, org.ID)
	require.NoError(t, err)
	event.Comment.ID = github.Int64(orig + 50)
	deliver()
	require.JSONEq(t, "null", string(query(orig+50, 2)["command_rejection"]))
	require.NoError(t, db.GormDB.Delete(duplicate).Error)

	// Cancel the caller while checking the holder or verifying the requesting PR.
	// Earlier writes in the same repository transaction must roll back.
	projects := []digger_config.Project{{Name: "a"}, {Name: "b"}}
	proposed := []scheduler.Job{{ProjectName: "a"}, {ProjectName: "b"}}
	for i, number := range []int{4, 2} {
		event.Comment.ID = github.Int64(orig + 60 + int64(i))
		event.Comment.Body = github.String("digger plan")
		ctx, cancel := context.WithCancel(t.Context())
		cancelledRequest := false
		client := &http.Client{Transport: commandOriginTransport(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, fmt.Sprintf("/pulls/%d", number)) {
				cancel()
				cancelledRequest = r.Context().Err() == context.Canceled
				return nil, context.Canceled
			}
			return transport.RoundTrip(r)
		})}
		gh := &ghci.GithubService{Client: github.NewClient(client), Owner: "example", RepoName: "infra"}
		err := performCommentPlanLocks(ctx, &event, org.ID, 1, gh, head, &digger_config.DiggerConfig{PrLocks: true}, projects, proposed)
		cancel()
		require.True(t, cancelledRequest)
		if number == 4 {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.ErrorIs(t, err, locking.ErrLockedByAnotherPR)
		}
		require.JSONEq(t, "null", string(query(event.Comment.GetID(), 2)["command_rejection"]))
		_, err = db.GetDiggerLock(repo.RepoFullName + "#a")
		require.Error(t, err, "a failed request must not leave its earlier project lock")
	}

	// Removing the block and restarting the handler cannot dispatch either rejected source.
	require.NoError(t, db.DeleteAllLocksAcquiredByPR(4, repo.RepoFullName, org.ID))
	event.Comment.ID = github.Int64(orig)
	event.Comment.Body = github.String("digger plan\n")
	deliver()
	event.Comment.ID = github.Int64(orig + 1)
	event.Comment.Body = github.String("digger plan -p b")
	deliver()
	require.Zero(t, ci.attempts)
	require.Zero(t, checks.Load())
	require.JSONEq(t, expected, string(query(orig, 2)["command_rejection"]))
	// A new command dispatches. Later rejection cannot erase even an ambiguous dispatch.
	ci.dispatchError = fmt.Errorf("lost workflow response")
	event.Comment.ID = github.Int64(orig + 100)
	deliver()
	require.Equal(t, 1, ci.attempts)
	require.NoError(t, db.DeleteAllLocksAcquiredByPR(2, repo.RepoFullName, org.ID))
	_, err = db.CreateDiggerLock(repo.RepoFullName+"#b", 4, org.ID)
	require.NoError(t, err)
	deliver()
	prior := query(event.Comment.GetID(), 2)
	require.JSONEq(t, "null", string(prior["command_rejection"]))
	var manifest models.CommandProvenance
	require.NoError(t, json.Unmarshal(prior["command_provenance"], &manifest))
	require.Len(t, manifest.Batches, 1)
	require.Len(t, manifest.Batches[0].Jobs, 1)
}
