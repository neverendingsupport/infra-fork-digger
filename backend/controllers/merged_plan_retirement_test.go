package controllers

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	ghci "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/gin-gonic/gin"
	"github.com/google/go-github/v61/github"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
)

const historicalPlanTestBody = "digger plan\n\n<!-- infrabot:digger-plan-recovery claim=3c7e9be1-fcb2-4e33-acdf-e167d28da631 blocker=17 trigger-comment=127 head=1111111111111111111111111111111111111111 -->"
const bundlePlanTestBody = "digger plan\n\n<!-- infrabot:bundle-plan:cb5971d9-ce59-46f6-b8c8-76522bfc2e67:1111111111111111111111111111111111111111:3c7e9be1-fcb2-4e33-acdf-e167d28da631 -->"

const multiProjectPlanTestBody = "digger plan -p a -p b"

func TestHistoricalPlanBody(t *testing.T) {
	for _, body := range []string{"digger plan", "digger plan -p dev", multiProjectPlanTestBody, "DIGGER PLAN -p team.Dev -p team-test -p prod_1", historicalPlanTestBody, bundlePlanTestBody} {
		require.True(t, historicalPlanBody(body))
		cmd, err := scheduler.GetCommandFromComment(body)
		require.NoError(t, err)
		require.Equal(t, scheduler.DiggerCommandPlan, *cmd)
	}
	for _, body := range []string{
		historicalPlanTestBody + "\ndigger apply", strings.Replace(historicalPlanTestBody, "digger plan", "digger apply", 1),
		strings.Replace(historicalPlanTestBody, "3c7e9be1", "bogus", 1), strings.Replace(historicalPlanTestBody, "trigger-comment=127", "trigger-comment=0", 1),
		strings.Replace(historicalPlanTestBody, "head=", "unknown=", 1), "digger plan\n\n<!-- other -->",
		bundlePlanTestBody + "\ndigger apply",
		multiProjectPlanTestBody + " trailing",
		multiProjectPlanTestBody + "\n---",
		multiProjectPlanTestBody + "\ndigger apply",
		multiProjectPlanTestBody + " -d dev",
		multiProjectPlanTestBody + " --force",
		multiProjectPlanTestBody + " -p",
		"digger plan -p a -P b",
		"digger plan -p a\n-p b",
		strings.Replace(bundlePlanTestBody, "digger plan", "digger plan -p dev", 1),
		strings.Replace(bundlePlanTestBody, "cb5971d9", "bogus", 1),
		strings.Replace(bundlePlanTestBody, "11111111", "ABCDEFGH", 1),
		strings.Replace(bundlePlanTestBody, ":3c7e9be1", ":extra:3c7e9be1", 1),
		strings.Replace(bundlePlanTestBody, "\n\n", "\n", 1),
	} {
		require.False(t, historicalPlanBody(body), body)
	}
}

func TestMergedPlanRetirementAuthenticatedAPI(t *testing.T) {
	t.Run("multiple_projects", func(t *testing.T) {
		testMergedPlanRetirementAuthenticatedAPI(t, "digger plan -p a -p b -p c")
	})
	t.Run("recovery_plan", func(t *testing.T) {
		testMergedPlanRetirementAuthenticatedAPI(t, historicalPlanTestBody)
	})
	t.Run("initial_bundle_plan", func(t *testing.T) {
		testMergedPlanRetirementAuthenticatedAPI(t, bundlePlanTestBody)
	})
}

func testMergedPlanRetirementAuthenticatedAPI(t *testing.T, originalBody string) {
	t.Helper()
	db := CommandPostgresDB(t)
	prev := models.DB
	models.DB = db
	t.Cleanup(func() { models.DB = prev })
	t.Setenv("DIGGER_INTERNAL_SECRET", "internal-test")
	org := models.Organisation{Name: "source-tests", ExternalId: "source-tests", ExternalSource: "fixture"}
	require.NoError(t, db.GormDB.Create(&org).Error)
	repo := models.Repo{Name: "repo", RepoFullName: "owner/repo", OrganisationID: org.ID, GithubAppId: 17, GithubAppInstallationId: 29}
	require.NoError(t, db.GormDB.Create(&repo).Error)
	_, err := db.CreateGithubInstallationLink(&org, 29)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(29, 17, "owner", 42, repo.RepoFullName)
	require.NoError(t, err)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	created := github.Timestamp{Time: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)}
	updated := created
	merged := true
	body := originalBody
	mergeSHA := strings.Repeat("a", 40)
	fixture := planContextAPITestGitHub{key: key, installedAt: &created,
		prMutator: func(_ int, _ *github.Repository, pr *github.PullRequest) {
			pr.State = github.String("closed")
			pr.Merged = &merged
			pr.MergedAt = &github.Timestamp{Time: created.Time.Add(time.Hour)}
			pr.MergeCommitSHA = &mergeSHA
		},
		commentResponse: func(req *http.Request) *github.IssueComment {
			return &github.IssueComment{ID: github.Int64(456), Body: &body, CreatedAt: &created, UpdatedAt: &updated, IssueURL: github.String("http://" + req.Host + "/repos/owner/repo/issues/2")}
		},
	}
	controller := DiggerController{GithubClientProvider: fixture.start(t)}
	router := gin.New()
	router.POST("/api/repos/:repo_id/pulls/:pr_number/plan-comments/:comment_id/retire", middleware.InternalApiAuth(), middleware.HeadersApiAuth(), controller.RetireMergedPlanApi)
	request := mergedPlanRequest{Version: 1, MergedPlanSource: models.MergedPlanSource{
		RepositoryID: 10, AppID: 17, InstallationID: 29,
		BodySHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(body))), SourceCreatedAt: created.Time,
	}}
	send := func(orgID, secret string) *httptest.ResponseRecorder {
		encoded, err := json.Marshal(request)
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/repos/%06d/pulls/002/plan-comments/00456/retire", repo.ID), bytes.NewReader(encoded))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("DIGGER_ORG_ID", orgID)
		req.Header.Set("DIGGER_ORG_SOURCE", org.ExternalSource)
		req.Header.Set("DIGGER_USER_ID", "migration-owner")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		return w
	}
	t.Setenv("DIGGER_MERGED_PLAN_RETIREMENT_ENABLED", "false")
	require.Equal(t, 503, send(org.ExternalId, "internal-test").Code)
	t.Setenv("DIGGER_MERGED_PLAN_RETIREMENT_ENABLED", "true")
	t.Run("logs validated identifiers on storage failure", func(t *testing.T) {
		var output bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
		t.Cleanup(func() { slog.SetDefault(previous) })
		failed := db.GormDB.WithContext(t.Context())
		failed.AddError(errors.New("fixture database diagnostic"))
		models.DB = &models.Database{GormDB: failed}
		t.Cleanup(func() { models.DB = db })

		result := send(org.ExternalId, "internal-test")
		require.Equal(t, http.StatusServiceUnavailable, result.Code)
		require.JSONEq(t, `{"reason":"retirement_unavailable"}`, result.Body.String())
		var record map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(output.Bytes(), &record))
		require.JSONEq(t, fmt.Sprint(repo.ID), string(record["repo_id"]))
		require.JSONEq(t, "2", string(record["pr"]))
		require.JSONEq(t, "456", string(record["source_comment_id"]))
		require.JSONEq(t, `"digger.plan.retirement_unavailable"`, string(record["msg"]))
		require.JSONEq(t, `"internal_error"`, string(record["reason"]))
		require.NotContains(t, output.String(), "fixture database diagnostic")
	})
	require.Equal(t, 403, send(org.ExternalId, "other-credential").Code)
	require.Equal(t, 404, send("foreign", "internal-test").Code)
	request.InstallationID++
	require.Equal(t, 404, send(org.ExternalId, "internal-test").Code)
	request.InstallationID--
	setInstalledAt := func(at *github.Timestamp) {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		fixture.installedAt = at
	}
	later := &github.Timestamp{Time: created.Add(time.Second)}
	for _, tc := range []struct {
		name        string
		installedAt *github.Timestamp
	}{
		{"missing installation creation time", nil},
		{"zero installation creation time", &github.Timestamp{}},
		{"installation created after the comment", later},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setInstalledAt(tc.installedAt)
			priorCalls := len(fixture.requests())
			response := send(org.ExternalId, "internal-test")
			require.Equal(t, http.StatusNotFound, response.Code, response.Body.String())
			require.JSONEq(t, `{"reason":"repository_binding_unavailable"}`, response.Body.String())
			require.Equal(t, []string{"GET /repos/owner/repo/installation"}, fixture.requests()[priorCalls:])
			var decisions int64
			require.NoError(t, db.GormDB.Table("command_decisions").Count(&decisions).Error)
			require.Zero(t, decisions)
		})
	}
	// A later timestamp supplied by the caller must still match the original comment.
	setInstalledAt(later)
	request.SourceCreatedAt = created.Add(2 * time.Second)
	response := send(org.ExternalId, "internal-test")
	require.Equal(t, http.StatusConflict, response.Code)
	require.JSONEq(t, `{"reason":"original_plan_creation_unverified"}`, response.Body.String())
	request.SourceCreatedAt = created.Time
	setInstalledAt(&created)
	merged = false
	require.Equal(t, 409, send(org.ExternalId, "internal-test").Code)
	merged = true
	updated.Time = updated.Add(time.Second)
	require.Equal(t, 409, send(org.ExternalId, "internal-test").Code)
	updated = created
	body = "digger apply"
	require.Equal(t, 409, send(org.ExternalId, "internal-test").Code)
	body = originalBody

	projection := "pr_number=2&source_comment_id=456&command_rejection_version=2&command_retirement_version=1"
	before := getRejectionEvidence(t, &repo, &org, projection, 200)
	require.JSONEq(t, "null", string(before["command_retirement"]))
	// An installation created at the same instant as the comment qualifies.
	priorCalls := len(fixture.requests())
	result := send(org.ExternalId, "internal-test")
	require.Equal(t, 200, result.Code, result.Body.String())
	require.Equal(t, []string{
		"GET /repos/owner/repo/installation", "POST /app/installations/29/access_tokens",
		"GET /repos/owner/repo/pulls/2", "GET /repos/owner/repo/issues/comments/456",
	}, fixture.requests()[priorCalls:])
	var accepted struct {
		Retirement models.MergedPlanRetirement `json:"command_retirement"`
	}
	require.NoError(t, json.Unmarshal(result.Body.Bytes(), &accepted))
	r := accepted.Retirement
	require.Equal(t, request.MergedPlanSource, r.MergedPlanSource)
	require.Equal(t, "clear", r.SettlementState)
	require.Equal(t, "unknown", r.PriorExecution)
	require.True(t, r.RedeliveryFenced)
	require.Equal(t, mergeSHA, r.MergeCommitSHA)
	require.Equal(t, planContextAPITestHead, r.MergedHeadSHA)
	require.Equal(t, repo.RepoFullName, r.RepoFullName)
	require.Equal(t, 2, r.PRNumber)
	require.EqualValues(t, 456, r.SourceCommentID)
	setInstalledAt(&github.Timestamp{Time: created.Add(-time.Second)})
	require.JSONEq(t, result.Body.String(), send(org.ExternalId, "internal-test").Body.String())
	// Reconnect with a fresh pool, then exercise the unmodified .nes.15 admission boundary.
	models.DB = &models.Database{GormDB: commandFixturePostgresConnect(t, db.GormDB.Dialector.(*postgres.Dialector).DSN)}
	var event github.IssueCommentEvent
	require.NoError(t, json.Unmarshal([]byte(issueCommentPayload), &event))
	event.Repo.ID = github.Int64(10)
	event.Repo.FullName = &repo.RepoFullName
	event.Comment.ID = github.Int64(456)
	event.Comment.Body = &body
	event.Installation.ID = github.Int64(29)
	event.Comment.CreatedAt = &created
	event.Comment.UpdatedAt = &created
	for _, lockEnabled := range []bool{true, false} {
		err = performCommentPlanLocks(t.Context(), &event, org.ID, 17, &ghci.GithubService{}, r.MergedHeadSHA, &digger_config.DiggerConfig{PrLocks: lockEnabled}, []digger_config.Project{{Name: "dev"}}, []scheduler.Job{{ProjectName: "dev"}})
		require.ErrorIs(t, err, errCommentPlanFenced)
	}
	var count int64
	for _, m := range []any{&models.DiggerLock{}, &models.DiggerJob{}, &models.BatchCommandOrigin{}} {
		require.NoError(t, db.GormDB.Model(m).Count(&count).Error)
		require.Zero(t, count)
	}
	after := getRejectionEvidence(t, &repo, &org, projection, 200)
	require.JSONEq(t, string(before["command_provenance"]), string(after["command_provenance"]))
	require.JSONEq(t, "null", string(after["command_rejection"]))
	expected, err := json.Marshal(r)
	require.NoError(t, err)
	require.JSONEq(t, string(expected), string(after["command_retirement"]))
	require.NotContains(t, getRejectionEvidence(t, &repo, &org, "pr_number=2&source_comment_id=456", 200), "command_retirement")
	require.JSONEq(t, "null", string(getRejectionEvidence(t, &repo, &org, strings.Replace(projection, "456", "455", 1), 200)["command_retirement"]))
	getRejectionEvidence(t, &repo, &org, projection+"&command_retirement_version=1", 400)
	require.NoError(t, db.GormDB.Model(&models.GithubAppInstallationLink{}).Where("organisation_id=?", org.ID).Update("status", models.GithubAppInstallationLinkInactive).Error)
	require.JSONEq(t, "null", string(getRejectionEvidence(t, &repo, &org, projection, 200)["command_retirement"]))
}
