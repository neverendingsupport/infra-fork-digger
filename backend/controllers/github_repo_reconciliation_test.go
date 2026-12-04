package controllers

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/gin-gonic/gin"
	"github.com/google/go-github/v61/github"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestGithubRepositoryReconciliation(t *testing.T) {
	const (
		target       = "neverendingsupport/infra-digger-sandbox"
		installation = int64(171074811)
		repository   = int64(1417342376)
		path         = "/api/github/reconcile-repository"
	)
	requestBody := fmt.Sprintf(`{"repository":%q,"installation_id":%d,"repository_id":%d}`, target, installation, repository)
	for _, tc := range []struct {
		name, state, access, scope string
		status                     int
		githubCalls                int
	}{
		{name: "create", status: 200, githubCalls: 1},
		{name: "restore", state: "deleted", status: 200, githubCalls: 1},
		{name: "idempotent", state: "active", status: 200, githubCalls: 1},
		{name: "public metadata not sufficient", access: "other", status: 403, githubCalls: 1},
		{name: "repository number mismatch", access: "wrong id", status: 403, githubCalls: 1},
		{name: "provider unavailable", access: "failure", status: 502, githubCalls: 1},
		{name: "deactivated membership", state: "inactive membership", status: 403},
		{name: "different organisation", scope: "other org", status: 403},
		{name: "different installation", scope: "other installation", status: 403},
		{name: "different configured repository", scope: "other repo", status: 403},
		{name: "disabled endpoint", scope: "disabled", status: 404},
		{name: "without internal authentication", scope: "bad auth", status: 403},
		{name: "dash separated name collision", state: "collision", status: 409, githubCalls: 1},
		{name: "stale repo installation", state: "previous installation", status: 409, githubCalls: 1},
		{name: "installation revoked while verifying", access: "revoked", status: 409, githubCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, org, firstRepo := commandPipelineDBFor(t, target, installation)
			require.NoError(t, db.GormDB.Model(&firstRepo).Updates(map[string]any{
				"name": "neverendingsupport-infra-terraform", "repo_full_name": "neverendingsupport/infra-terraform",
			}).Error)
			before := models.Repo{}
			require.NoError(t, db.GormDB.First(&before, firstRepo.ID).Error)

			var prior models.Repo
			if tc.state == "deleted" || tc.state == "active" || tc.state == "collision" || tc.state == "previous installation" {
				prior = models.Repo{
					Name: strings.ReplaceAll(target, "/", "-"), RepoFullName: target, OrganisationID: org.ID,
					VCS: models.DiggerVCSGithub, GithubAppId: 1, GithubAppInstallationId: installation,
					DefaultBranch: "unchanged",
				}
				if tc.state == "collision" {
					prior.RepoFullName = "neverendingsupport-infra/digger-sandbox"
				}
				if tc.state == "previous installation" {
					prior.GithubAppInstallationId--
				}
				require.NoError(t, db.GormDB.Create(&prior).Error)
				if tc.state == "deleted" {
					require.NoError(t, db.GormDB.Delete(&prior).Error)
				}
			}
			if tc.state == "inactive membership" {
				_, err := db.GithubRepoRemoved(installation, 1, target)
				require.NoError(t, err)
			}

			var callback *models.DiggerJob
			if tc.name == "create" {
				batch := models.DiggerBatch{ID: uuid.New(), RepoFullName: target,
					VCS: models.DiggerVCSGithub, GithubInstallationId: installation}
				require.NoError(t, db.GormDB.Create(&batch).Error)
				job, err := db.CreateDiggerJob(batch.ID, []byte("{}"), "workflow.yml", nil, nil, "lazy", "beta")
				require.NoError(t, err)
				callback = job
				callback.Status, callback.StatusUpdatedAt = scheduler.DiggerJobStarted, time.Now().UTC()
				callback.WorkflowRunID, callback.WorkflowRunAttempt = 42, 1
				_, err = db.AcceptDiggerJobCallback(callback, org.ID)
				require.ErrorIs(t, err, models.ErrDiggerJobCallbackForbidden)
			}

			repoFullName, repoID := target, repository
			if tc.access == "other" {
				repoFullName = "neverendingsupport/some-public-repo"
			}
			if tc.access == "wrong id" {
				repoID++
			}
			githubPath := make(chan string, 2)
			githubServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				githubPath <- r.URL.Path
				if tc.access == "failure" {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if tc.access == "revoked" {
					// Simulate a removal after the first read but before the repository transaction.
					_, err := db.GithubRepoRemoved(installation, 1, target)
					if err != nil {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
				}
				fmt.Fprintf(w, `{"repositories":[{"id":%d,"full_name":%q,"name":"infra-digger-sandbox","owner":{"login":"neverendingsupport"},"default_branch":"main","clone_url":"https://github.com/%s.git","html_url":"https://github.com/%s"}]}`, repoID, repoFullName, target, target)
			}))
			defer githubServer.Close()
			p := testGithubInstallationProvider{url: githubServer.URL, Client: githubServer.Client()}

			t.Setenv("DIGGER_INTERNAL_SECRET", "test-reconcile")
			t.Setenv(repositoryReconciliationTarget, target)
			body, orgID, token := requestBody, org.ExternalId, "test-reconcile"
			switch tc.scope {
			case "disabled":
				t.Setenv(repositoryReconciliationTarget, "")
			case "other repo":
				t.Setenv(repositoryReconciliationTarget, "neverendingsupport/infra-terraform")
			case "other org":
				orgID = "another-org"
			case "other installation":
				body = strings.Replace(body, fmt.Sprint(installation), "100", 1)
			case "bad auth":
				token = ""
			}
			r := gin.New()
			group := r.Group("/api").Use(middleware.InternalApiAuth(), middleware.HeadersApiAuth())
			group.POST("/github/reconcile-repository", (DiggerController{GithubClientProvider: p}).ReconcileGithubRepositoryApi)
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("DIGGER_ORG_ID", orgID)
			req.Header.Set("DIGGER_ORG_SOURCE", org.ExternalSource)
			req.Header.Set("DIGGER_USER_ID", "operator")
			response := httptest.NewRecorder()
			r.ServeHTTP(response, req)
			require.Equal(t, tc.status, response.Code, response.Body.String())
			require.Len(t, githubPath, tc.githubCalls)
			if tc.githubCalls > 0 {
				require.Equal(t, "/installation/repositories", <-githubPath)
			}
			after := models.Repo{}
			require.NoError(t, db.GormDB.First(&after, firstRepo.ID).Error)
			require.Equal(t, before, after, "the serving writer record must remain unchanged")

			if callback != nil {
				_, err := db.AcceptDiggerJobCallback(callback, org.ID+1)
				require.ErrorIs(t, err, models.ErrDiggerJobCallbackForbidden)
				_, err = db.AcceptDiggerJobCallback(callback, org.ID)
				require.NoError(t, err)
				callback.Status = scheduler.DiggerJobSucceeded
				callback.StatusUpdatedAt = callback.StatusUpdatedAt.Add(time.Second)
				got, err := db.AcceptDiggerJobCallback(callback, org.ID)
				require.NoError(t, err)
				require.EqualValues(t, 2, got.CallbackRevision)
				require.NoError(t, db.GormDB.Model(&models.DiggerBatch{}).Where("id = ?", callback.BatchID).
					Update("github_installation_id", installation-1).Error)
				_, err = db.AcceptDiggerJobCallback(callback, org.ID)
				require.ErrorIs(t, err, models.ErrDiggerJobCallbackForbidden, "a stale installation still cannot report")

			}

			if tc.status == 200 {
				var got models.Repo
				require.NoError(t, db.GormDB.Where("organisation_id = ? AND repo_full_name = ?", org.ID, target).First(&got).Error)
				if prior.ID != 0 {
					require.Equal(t, prior.ID, got.ID)
				}
				require.Equal(t, installation, got.GithubAppInstallationId)
				if tc.state == "active" {
					require.Equal(t, "unchanged", got.DefaultBranch)
				} else {
					require.Equal(t, "main", got.DefaultBranch)
				}
			} else if prior.ID == 0 {
				var got int64
				require.NoError(t, db.GormDB.Model(&models.Repo{}).Where("repo_full_name = ?", target).Count(&got).Error)
				require.Zero(t, got, "refused requests must not record repository ownership")
			}
		})
	}
}

// Supply a GitHub client with network access limited to the test server.
type testGithubInstallationProvider struct {
	utils.DiggerGithubClientMockProvider
	url    string
	Client *http.Client
}

func (p testGithubInstallationProvider) Get(appID, installationID int64) (*github.Client, *string, error) {
	if appID != 1 || installationID != 171074811 {
		return nil, nil, fmt.Errorf("unexpected App or installation %d/%d", appID, installationID)
	}
	client := github.NewClient(p.Client)
	client.BaseURL, _ = url.Parse(p.url + "/")
	return client, nil, nil
}
