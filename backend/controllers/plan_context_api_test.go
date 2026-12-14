package controllers

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/go-github/v61/github"
	"github.com/stretchr/testify/require"
)

const (
	planContextAPITestApp          int64 = 17
	planContextAPITestInstallation int64 = 29
	planContextAPITestAccount      int64 = 42
	planContextAPITestHead               = "2222222222222222222222222222222222222222"
	planContextAPITestSecret             = "plan-context-api-test-secret"
	planContextAPITestToken              = "installation-token"
	planContextAPITestRevision           = "fixture-revision"
	planContextAPITestObservedAt         = "2026-12-06T00:00:00Z"
	planContextAPITestOrgID              = 7
	planContextAPITestRepoID             = 42
	planContextAPITestRowID              = 321
	planContextAPITestOwnerPR            = 77
	planContextAPITestDisjointHead       = "4444444444444444444444444444444444444444"
	planContextAPITestOwnerHead          = "3333333333333333333333333333333333333333"
	planContextAPITestConfig             = `pr_locks: true
projects:
- name: alpha
  dir: alpha
- name: beta
  dir: beta
- name: gamma
  dir: gamma
`
)

type planContextAPITestKeys struct {
	utils.DiggerGithubClientMockProvider
	key     []byte
	baseURL *url.URL
}

func (p planContextAPITestKeys) AppSigningKey(_ context.Context, appID int64) ([]byte, error) {
	if appID != planContextAPITestApp {
		return nil, fmt.Errorf("unexpected signing key request for App %d", appID)
	}
	return p.key, nil
}

func (p planContextAPITestKeys) NewClient(httpClient *http.Client) (*github.Client, error) {
	client := github.NewClient(httpClient)
	client.BaseURL = p.baseURL
	return client, nil
}

type planContextAPITestGitHub struct {
	key               *rsa.PrivateKey
	config            string
	files             []*github.CommitFile
	prNumber          int
	head              string
	uninstalledPublic bool
	installedPublic   bool
	installationApp   int64
	installedAt       *github.Timestamp
	reboundApp        bool
	prMutator         func(int, *github.Repository, *github.PullRequest)
	commentResponse   func(*http.Request) *github.IssueComment
	afterConfig       func()
	mu                sync.Mutex
	calls             []string
	prReads           int
}

func (s *planContextAPITestGitHub) authorizeApp(req *http.Request) error {
	raw, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return errors.New("missing App JWT")
	}
	_, err := jwt.Parse(raw, func(_ *jwt.Token) (any, error) { return &s.key.PublicKey, nil },
		jwt.WithValidMethods([]string{"RS256"}), jwt.WithIssuer(strconv.FormatInt(planContextAPITestApp, 10)),
		jwt.WithExpirationRequired(), jwt.WithIssuedAt())
	return err
}

func (s *planContextAPITestGitHub) start(t *testing.T) utils.GithubClientProvider {
	t.Helper()
	prNumber, head := 2, planContextAPITestHead
	if s.prNumber != 0 {
		prNumber = s.prNumber
		head = s.head
	}
	prPath := fmt.Sprintf("/repos/owner/repo/pulls/%d", prNumber)
	configTransport := scopeTestTransport(t, head, s.config, s.files,
		func(req *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("unexpected GitHub call %s %s", req.Method, req.URL)
		})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()

		path := req.URL.Path
		call := req.Method + " " + path
		for _, endpoint := range []string{"commits", "trees", "blobs"} {
			if prefix := "/repos/owner/repo/git/" + endpoint + "/"; strings.HasPrefix(path, prefix) {
				call = req.Method + " " + prefix + ":sha"
			}
		}
		s.calls = append(s.calls, call)

		switch path {
		case "/repos/owner/repo/installation", "/app/installations/29/access_tokens":
			if err := s.authorizeApp(req); err != nil {
				t.Errorf("%s: invalid App authentication: %v", call, err)
				http.Error(w, "invalid App JWT", http.StatusUnauthorized)
				return
			}
		default:
			if req.Method != http.MethodGet || req.Header.Get("Authorization") != "token "+planContextAPITestToken {
				t.Errorf("unexpected GitHub method or authentication for %s", call)
				http.Error(w, "unexpected GitHub method or authentication", http.StatusUnauthorized)
				return
			}
		}

		var resp *http.Response
		var err error
		switch call {
		case "GET /repos/owner/repo/installation":
			if s.uninstalledPublic {
				resp, err = scopeTestResponse(req, http.StatusNotFound, gin.H{"message": "Not Found"})
				break
			}
			app := s.installationApp
			if app == 0 {
				app = planContextAPITestApp
			}
			if s.reboundApp && s.prReads > 0 {
				app++
			}
			resp, err = scopeTestResponse(req, http.StatusOK, github.Installation{
				ID: github.Int64(planContextAPITestInstallation), AppID: github.Int64(app),
				Account:   &github.User{ID: github.Int64(planContextAPITestAccount), Login: github.String("owner")},
				CreatedAt: s.installedAt,
			})
		case "POST /app/installations/29/access_tokens":
			resp, err = scopeTestResponse(req, http.StatusCreated, gin.H{
				"token": planContextAPITestToken, "expires_at": time.Now().Add(time.Hour).UTC(),
			})
		case "GET /repos/owner/repo", "GET " + prPath:
			repo, pr := scopeTestPR(head)
			pr.Number = github.Int(prNumber)
			repo.Owner.ID = github.Int64(planContextAPITestAccount)
			repo.Private = github.Bool(!s.uninstalledPublic && !s.installedPublic)
			pr.ChangedFiles = github.Int(len(s.files))
			if s.prMutator != nil {
				s.prMutator(s.prReads, repo, pr)
			}
			if path == "/repos/owner/repo" {
				resp, err = scopeTestResponse(req, http.StatusOK, repo)
			} else {
				s.prReads++
				resp, err = scopeTestResponse(req, http.StatusOK, struct {
					*github.PullRequest
					Labels []*github.Label `json:"labels"`
				}{pr, pr.Labels})
			}
		case "GET /repos/owner/repo/issues/comments/456":
			if s.commentResponse == nil {
				t.Error("unexpected comment lookup")
				return
			}
			resp, err = scopeTestResponse(req, http.StatusOK, s.commentResponse(req))
		case "GET " + prPath + "/files":
			resp, err = scopeTestResponse(req, http.StatusOK, s.files)
		case "GET /repos/owner/repo/git/commits/:sha",
			"GET /repos/owner/repo/git/trees/:sha",
			"GET /repos/owner/repo/git/blobs/:sha":
			resp, err = configTransport(req)
		default:
			err = fmt.Errorf("unexpected GitHub call %s %s", req.Method, req.URL)
		}
		if err != nil {
			t.Error(err)
			http.Error(w, "fixture failure", http.StatusInternalServerError)
			return
		}
		if s.afterConfig != nil && call == "GET /repos/owner/repo/git/blobs/:sha" {
			s.afterConfig()
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		if _, err := io.Copy(w, resp.Body); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	return planContextAPITestKeys{
		key:     pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(s.key)}),
		baseURL: baseURL,
	}
}

func (s *planContextAPITestGitHub) requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

var planContextAPITestInitialCalls = []string{
	"GET /repos/owner/repo/installation", "POST /app/installations/29/access_tokens",
	"GET /repos/owner/repo", "GET /repos/owner/repo/pulls/2",
	"GET /repos/owner/repo/pulls/2/files",
	"GET /repos/owner/repo/git/commits/:sha", "GET /repos/owner/repo/git/trees/:sha", "GET /repos/owner/repo/git/blobs/:sha",
}

var planContextAPITestTrailingCalls = []string{
	"GET /repos/owner/repo/installation", "GET /repos/owner/repo", "GET /repos/owner/repo/pulls/2",
}

type planContextAPITestFixture struct {
	github *planContextAPITestGitHub
	router *gin.Engine
	org    models.Organisation
	repo   models.Repo
}

func (f planContextAPITestFixture) request(method, pr, rawQuery string, modifyHeaders func(http.Header)) *httptest.ResponseRecorder {
	path := fmt.Sprintf("/api/repos/%d/pulls/%s/plan-context?%s", f.repo.ID, pr, rawQuery)
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Authorization", "Bearer "+planContextAPITestSecret)
	req.Header.Set("DIGGER_ORG_ID", f.org.ExternalId)
	req.Header.Set("DIGGER_ORG_SOURCE", f.org.ExternalSource)
	req.Header.Set("DIGGER_USER_ID", "fixture-user")
	if modifyHeaders != nil {
		modifyHeaders(req.Header)
	}
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, req)
	return w
}

func planContextAPITestQuery() url.Values {
	return url.Values{
		"version": {"1"}, "trigger": {"comment_plan"},
		"expected_head_sha": {planContextAPITestHead}, "expected_base_sha": {staleSha}, "expected_base_ref": {"main"},
	}
}

func planContextAPITestError(t *testing.T, response *httptest.ResponseRecorder, status int, reason string) {
	t.Helper()
	require.Equal(t, status, response.Code, response.Body.String())
	if reason != "" {
		require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
		require.JSONEq(t, fmt.Sprintf(`{"version":1,"reason":%q}`, reason), response.Body.String())
	}
}

func planContextAPITestAssertFixture(t *testing.T, w *httptest.ResponseRecorder, before time.Time, filename string) {
	t.Helper()
	planContextAPITestError(t, w, http.StatusOK, "")
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "application/json; charset=utf-8", w.Header().Get("Content-Type"))

	var actual map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &actual))
	var observedAt time.Time
	require.NoError(t, json.Unmarshal(actual["observed_at"], &observedAt))
	require.False(t, observedAt.Before(before))
	require.False(t, observedAt.After(time.Now().UTC()))
	require.Equal(t, time.UTC, observedAt.Location())
	// The endpoint samples the live clock. The fixture freezes this one value
	// after checking that the endpoint returned a current UTC observation.
	actual["observed_at"] = json.RawMessage(strconv.Quote(planContextAPITestObservedAt))
	normalized, err := json.Marshal(actual)
	require.NoError(t, err)

	expected, err := os.ReadFile(filepath.Join("testdata", "plan-context", "v1", filename))
	require.NoError(t, err)
	require.JSONEq(t, string(expected), string(normalized))
}

func planContextAPITestState(t *testing.T, db *models.Database) map[string]string {
	t.Helper()
	state := make(map[string]string)
	var tables []string
	require.NoError(t, db.GormDB.Raw("SELECT tablename FROM pg_tables WHERE schemaname = 'public'").Scan(&tables).Error)
	require.Contains(t, tables, "digger_locks")
	for _, table := range tables {
		sql := fmt.Sprintf("SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r))::text, '[]') FROM public.%s AS r",
			`"`+strings.ReplaceAll(table, `"`, `""`)+`"`)
		var rows string
		require.NoError(t, db.GormDB.Raw(sql).Scan(&rows).Error, table)
		state[table] = rows
	}
	return state
}

func TestPlanContextRegisteredAPI(t *testing.T) {
	db := CommandPostgresDB(t)
	previous := models.DB
	models.DB = db
	t.Cleanup(func() { models.DB = previous })
	t.Setenv("DIGGER_INTERNAL_SECRET", planContextAPITestSecret)
	t.Setenv("DIGGER_FILENAME", "")
	t.Setenv("DIGGER_GENERATION_ENABLED", "0")

	org := models.Organisation{Name: "plan-context-api", ExternalId: "fixture-org", ExternalSource: "fixture"}
	org.ID = planContextAPITestOrgID
	foreign := models.Organisation{Name: "foreign", ExternalId: "foreign-org", ExternalSource: "fixture"}
	require.NoError(t, db.GormDB.Create(&org).Error)
	require.NoError(t, db.GormDB.Create(&foreign).Error)
	repo := models.Repo{
		Name: "repo", RepoFullName: "owner/repo", OrganisationID: org.ID,
		GithubAppId: planContextAPITestApp, GithubAppInstallationId: planContextAPITestInstallation,
	}
	repo.ID = planContextAPITestRepoID
	require.NoError(t, db.GormDB.Create(&repo).Error)
	link, err := db.CreateGithubInstallationLink(&org, planContextAPITestInstallation)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(planContextAPITestInstallation, planContextAPITestApp, "owner", int(planContextAPITestAccount), repo.RepoFullName)
	require.NoError(t, err)

	createLock := func(project string, owner int, orgID, rowID uint) models.DiggerLock {
		t.Helper()
		row := models.DiggerLock{Resource: repo.RepoFullName + "#" + project, LockId: owner, OrganisationID: orgID}
		row.ID = rowID
		require.NoError(t, db.GormDB.Create(&row).Error)
		return row
	}
	active := createLock("alpha", planContextAPITestOwnerPR, org.ID, planContextAPITestRowID)
	deleted := createLock("alpha", 99, org.ID, 0)
	require.NoError(t, db.GormDB.Delete(&deleted).Error)
	createLock("beta", 101, org.ID, 0)
	createLock("beta", 102, org.ID, 0)
	createLock("retired", 123456, foreign.ID, 0)
	state := planContextAPITestState(t, db)

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	setup := func(t *testing.T, provider *planContextAPITestGitHub) planContextAPITestFixture {
		t.Helper()
		provider.key = key
		if provider.config == "" {
			provider.config = planContextAPITestConfig
		}
		if provider.files == nil {
			provider.files = []*github.CommitFile{
				{Filename: github.String("alpha/main.tf"), Status: github.String("modified")},
				{Filename: github.String("beta/main.tf"), Status: github.String("modified")},
			}
		}
		controller := DiggerController{GithubClientProvider: provider.start(t)}
		router := gin.New()
		api := router.Group("/api")
		api.Use(middleware.InternalApiAuth(), middleware.HeadersApiAuth())
		controller.RegisterPlanContextAPI(api.Group("/repos"), planContextAPITestRevision)
		t.Cleanup(func() {
			require.Equal(t, state, planContextAPITestState(t, db), "the read must leave database rows unchanged")
		})
		return planContextAPITestFixture{github: provider, router: router, org: org, repo: repo}
	}

	t.Run("installed public repository with complete zero scope", func(t *testing.T) {
		f := setup(t, &planContextAPITestGitHub{installedPublic: true, files: []*github.CommitFile{}})
		w := f.request(http.MethodGet, "2", planContextAPITestQuery().Encode(), nil)
		planContextAPITestError(t, w, http.StatusOK, "")
		var body planContextResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		require.True(t, body.PlanScope.Complete)
		require.True(t, body.Locks.Complete)
		require.Equal(t, []planContextProject{}, body.PlanScope.Projects)
		require.Equal(t, []models.PlanContextLock{}, body.Locks.Resources)
		require.Equal(t, append(planContextAPITestInitialCalls, planContextAPITestTrailingCalls...), f.github.requests())
	})

	for _, tc := range []struct {
		fixture string
		pr      int
		head    string
		files   []string
		extra   []string
	}{
		{
			fixture: "exact-coverage.json", pr: 2, head: planContextAPITestHead,
			files: []string{"alpha/main.tf", "beta/main.tf"},
			extra: []string{"retired", "alpha", "vacant", "retired"},
		},
		{
			fixture: "overlap-a.json", pr: 2, head: planContextAPITestHead,
			files: []string{"alpha/main.tf"},
		},
		{
			fixture: "disjoint-a.json", pr: 2, head: planContextAPITestDisjointHead,
			files: []string{"gamma/main.tf"},
		},
		{
			fixture: "held-b.json", pr: planContextAPITestOwnerPR, head: planContextAPITestOwnerHead,
			files: []string{"alpha/main.tf"},
		},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			githubFixture := &planContextAPITestGitHub{prNumber: tc.pr, head: tc.head}
			for _, file := range tc.files {
				githubFixture.files = append(githubFixture.files, &github.CommitFile{
					Filename: github.String(file), Status: github.String("modified"),
				})
			}
			f := setup(t, githubFixture)
			query := planContextAPITestQuery()
			query.Set("expected_head_sha", tc.head)
			for _, project := range tc.extra {
				query.Add("extra_project", project)
			}
			pr := strconv.Itoa(tc.pr)
			before := time.Now().UTC()
			w := f.request(http.MethodGet, pr, query.Encode(), nil)
			planContextAPITestAssertFixture(t, w, before, tc.fixture)

			var calls []string
			for _, call := range append(planContextAPITestInitialCalls, planContextAPITestTrailingCalls...) {
				calls = append(calls, strings.Replace(call, "/pulls/2", "/pulls/"+pr, 1))
			}
			require.Equal(t, calls, f.github.requests())
		})
	}

	t.Run("selector with disabled locking still reports stored rows", func(t *testing.T) {
		f := setup(t, &planContextAPITestGitHub{config: strings.Replace(planContextAPITestConfig, "true", "false", 1)})
		query := planContextAPITestQuery()
		query.Set("project", "alpha")
		w := f.request(http.MethodGet, "2", query.Encode(), nil)
		planContextAPITestError(t, w, http.StatusOK, "")
		var body planContextResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		require.NotNil(t, body.Inputs.Selector)
		require.Equal(t, "alpha", *body.Inputs.Selector)
		require.False(t, body.Locking.Enabled)
		require.Equal(t, "backend_db", body.Locking.Backend)
		require.Equal(t, []planContextProject{{Name: "alpha", Resource: "owner/repo#alpha"}}, body.PlanScope.Projects)
		require.Equal(t, []models.PlanContextLock{{Project: "alpha", Resource: "owner/repo#alpha", State: "held",
			Owners: []models.PlanContextLockOwner{{RowID: active.ID, PRNumber: planContextAPITestOwnerPR}}}}, body.Locks.Resources)
	})

	t.Run("repository lock scope keeps the plan's projects", func(t *testing.T) {
		config := strings.Replace(planContextAPITestConfig, "pr_locks: true", "pr_locks: true\nlock_scope: repository", 1)
		f := setup(t, &planContextAPITestGitHub{config: config})
		query := planContextAPITestQuery()
		query.Set("project", "alpha")
		w := f.request(http.MethodGet, "2", query.Encode(), nil)
		planContextAPITestError(t, w, http.StatusOK, "")
		var body planContextResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		require.Equal(t, digger_config.LockScopeRepository, body.Locking.Scope)
		require.Equal(t, []planContextProject{{Name: "alpha", Resource: "owner/repo#alpha"}}, body.PlanScope.Projects)
	})

	for _, count := range []int{512, 513} {
		t.Run(fmt.Sprintf("%d configured projects", count), func(t *testing.T) {
			var config strings.Builder
			config.WriteString("pr_locks: true\nprojects:\n")
			for i := 0; i < count; i++ {
				fmt.Fprintf(&config, "- name: project-%03d\n  dir: shared\n", i)
			}
			f := setup(t, &planContextAPITestGitHub{config: config.String(), files: []*github.CommitFile{
				{Filename: github.String("shared/main.tf"), Status: github.String("modified")},
			}})
			query := planContextAPITestQuery()
			for i := 0; i < 128; i++ {
				query.Add("extra_project", fmt.Sprintf("extra-%03d", i))
			}
			w := f.request(http.MethodGet, "2", query.Encode(), nil)
			if count == 513 {
				planContextAPITestError(t, w, http.StatusRequestEntityTooLarge, "scope_budget_exceeded")
				require.Equal(t, planContextAPITestInitialCalls, f.github.requests())
				return
			}
			planContextAPITestError(t, w, http.StatusOK, "")
			var body planContextResponse
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
			require.True(t, body.PlanScope.Complete)
			require.True(t, body.Locks.Complete)
			require.Len(t, body.PlanScope.Projects, 512)
			require.Len(t, body.Locks.Resources, 640)
			require.Equal(t, "project-000", body.PlanScope.Projects[0].Name)
			require.Equal(t, "project-511", body.PlanScope.Projects[511].Name)
			for _, lock := range body.Locks.Resources {
				require.Equal(t, "owner/repo#"+lock.Project, lock.Resource)
				require.Equal(t, "unlocked", lock.State)
			}
			require.Equal(t, append(planContextAPITestInitialCalls, planContextAPITestTrailingCalls...), f.github.requests())
		})
	}

	t.Run("expected fingerprint differs", func(t *testing.T) {
		f := setup(t, &planContextAPITestGitHub{})
		query := planContextAPITestQuery()
		query.Set("expected_input_fingerprint", strings.Repeat("0", 64))
		w := f.request(http.MethodGet, "2", query.Encode(), nil)
		planContextAPITestError(t, w, http.StatusConflict, "inputs_changed")
		require.Equal(t, planContextAPITestInitialCalls, f.github.requests())
	})

	t.Run("auth and query rejections happen before GitHub", func(t *testing.T) {
		f := setup(t, &planContextAPITestGitHub{})
		valid := planContextAPITestQuery().Encode()
		for _, tc := range []struct {
			name, method, pr, query, header, value string
			status                                 int
			reason                                 string
		}{
			{name: "wrong internal secret", header: "Authorization", value: "Bearer wrong", status: 403},
			{name: "missing organisation", header: "DIGGER_ORG_ID", status: 400},
			{name: "wrong organisation", header: "DIGGER_ORG_ID", value: foreign.ExternalId, status: 404, reason: "repository_binding_unavailable"},
			{name: "wrong organisation source", header: "DIGGER_ORG_SOURCE", value: "other", status: 404, reason: "repository_binding_unavailable"},
			{name: "missing user", header: "DIGGER_USER_ID", status: 400},
			{name: "write method", method: http.MethodPost, status: 404},
			{name: "invalid PR number", pr: "0", status: 400, reason: "invalid_repository_or_pr"},
			{name: "overflowing PR number", pr: "2147483648", status: 400, reason: "invalid_repository_or_pr"},
			{name: "missing version", query: strings.Replace(valid, "&version=1", "", 1), status: 400, reason: "invalid_version"},
			{name: "duplicate scalar", query: valid + "&version=1", status: 400, reason: "invalid_query"},
			{name: "malformed encoding", query: valid + "&project=%Q", status: 400, reason: "invalid_query"},
			{name: "missing base ref", query: strings.Replace(valid, "expected_base_ref=main&", "", 1), status: 400, reason: "invalid_generation"},
			{name: "unsupported parameter", query: valid + "&flags=-auto-approve", status: 422, reason: "unsupported_parameter"},
			{name: "unsupported action", query: strings.Replace(valid, "comment_plan", "pull_request_plan&action=closed", 1), status: 422, reason: "unsupported_trigger"},
			{name: "foreign resource prefix", query: valid + "&extra_project=other%2Frepo%23alpha", status: 400, reason: "invalid_project"},
			{name: "extra count budget", query: valid + strings.Repeat("&extra_project=alpha", 129), status: 413, reason: "request_budget_exceeded"},
			{name: "raw byte budget", query: valid + "&project=" + strings.Repeat("a", 32768), status: 413, reason: "request_budget_exceeded"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				method, pr, query := tc.method, tc.pr, tc.query
				if method == "" {
					method = http.MethodGet
				}
				if pr == "" {
					pr = "2"
				}
				if query == "" {
					query = valid
				}
				w := f.request(method, pr, query, func(h http.Header) {
					if tc.header != "" {
						h.Set(tc.header, tc.value)
					}
				})
				planContextAPITestError(t, w, tc.status, tc.reason)
				require.Empty(t, f.github.requests())
			})
		}
	})

	for _, tc := range []struct {
		name   string
		github *planContextAPITestGitHub
		status int
		reason string
		calls  int
	}{
		{name: "public repository without installation", github: &planContextAPITestGitHub{uninstalledPublic: true}, status: 404, reason: "repository_or_pull_unavailable", calls: 1},
		{name: "wrong GitHub App", github: &planContextAPITestGitHub{installationApp: 88}, status: 403, reason: "installation_mismatch", calls: 1},
		{name: "App changes before the trailing read", github: &planContextAPITestGitHub{reboundApp: true}, status: 403, reason: "installation_mismatch", calls: 9},
		{name: "files exceed provider budget", github: &planContextAPITestGitHub{prMutator: func(_ int, _ *github.Repository, pr *github.PullRequest) {
			pr.ChangedFiles = github.Int(3001)
		}}, status: 413, reason: "scope_budget_exceeded", calls: 4},
		{name: "same SHA base retarget", github: &planContextAPITestGitHub{prMutator: func(read int, _ *github.Repository, pr *github.PullRequest) {
			if read > 0 {
				pr.Base.Ref = github.String("release")
			}
		}}, status: 409, reason: "generation_changed", calls: 11},
		{name: "trailing labels change", github: &planContextAPITestGitHub{prMutator: func(read int, _ *github.Repository, pr *github.PullRequest) {
			if read > 0 {
				pr.Labels = []*github.Label{{Name: github.String("digger:no-cache")}}
			}
		}}, status: 409, reason: "generation_changed", calls: 11},
		{name: "repository ID changes with the same name", github: &planContextAPITestGitHub{prMutator: func(read int, repo *github.Repository, _ *github.PullRequest) {
			if read > 0 {
				repo.ID = github.Int64(998)
			}
		}}, status: 409, reason: "generation_changed", calls: 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t, tc.github)
			w := f.request(http.MethodGet, "2", planContextAPITestQuery().Encode(), nil)
			planContextAPITestError(t, w, tc.status, tc.reason)
			require.Len(t, f.github.requests(), tc.calls)
		})
	}

	t.Run("changed binding before lock snapshot", func(t *testing.T) {
		originalUpdatedAt := link.UpdatedAt
		f := setup(t, &planContextAPITestGitHub{afterConfig: func() {
			err := db.GormDB.Model(&models.GithubAppInstallationLink{}).Where("id = ?", link.ID).
				Update("status", models.GithubAppInstallationLinkInactive).Error
			if err != nil {
				t.Error(err)
			}
		}})
		t.Cleanup(func() {
			require.NoError(t, db.GormDB.Model(link).UpdateColumns(map[string]any{
				"status": models.GithubAppInstallationLinkActive, "updated_at": originalUpdatedAt,
			}).Error)
		})
		w := f.request(http.MethodGet, "2", planContextAPITestQuery().Encode(), nil)
		planContextAPITestError(t, w, http.StatusNotFound, "repository_binding_unavailable")
		require.Equal(t, planContextAPITestInitialCalls, f.github.requests())
	})
}

func TestPlanContextRequiresProviderRevision(t *testing.T) {
	for _, revision := range []string{"", "dev"} {
		_, err := (DiggerController{}).readPlanContext(t.Context(), revision, planContextRequest{}, "", "")
		var failure *planContextScopeError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, http.StatusServiceUnavailable, failure.Status)
		require.Equal(t, "provider_revision_unavailable", failure.Reason)
	}
}

func TestPlanContextRepositoryIDRange(t *testing.T) {
	query := planContextAPITestQuery().Encode()
	for _, id := range []string{"18446744073709551615", "9223372036854775808", "42\n"} {
		_, err := readPlanContextRequest(id, "2", query)
		var failure *planContextScopeError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "invalid_repository_or_pr", failure.Reason)
	}
}
