package controllers

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/google/go-github/v61/github"
	"github.com/stretchr/testify/require"
)

const scopeParityYAML = `pr_locks: true
projects:
- name: modules
  dir: stacks/modules
  terragrunt: true
  include_patterns: ["shared/network/**"]
- name: excluded
  dir: unrelated
  include_patterns: ["shared/**"]
  exclude_patterns: ["shared/network/**"]
- name: deployment
  dir: deploy
  branch: release
  depends_on: [modules]
- name: direct-peer
  dir: stacks/peer
- name: shared
  dir: stacks/shared
  depends_on: [modules, direct-peer]
- name: sibling
  dir: stacks/sibling
  depends_on: [direct-peer]
- name: release-root
  dir: stacks/release-root
  branch: release
- name: release-child
  dir: stacks/release-child
  depends_on: [release-root]
- name: old-path
  dir: previous
`

func scopeTestPR(head string) (*github.Repository, *github.PullRequest) {
	repo := &github.Repository{ID: github.Int64(10), Name: github.String("repo"), FullName: github.String("owner/repo"), Owner: &github.User{Login: github.String("owner")}, DefaultBranch: github.String("main")}
	pr := &github.PullRequest{Number: github.Int(2), State: github.String("open"), Merged: github.Bool(false), Draft: github.Bool(false), ChangedFiles: github.Int(2), Labels: []*github.Label{}, Head: &github.PullRequestBranch{Ref: github.String("feature"), SHA: &head, Repo: repo}, Base: &github.PullRequestBranch{Ref: github.String("main"), SHA: github.String(staleSha), Repo: repo}}
	return repo, pr
}

func scopeTestResponse(r *http.Request, status int, body any) (*http.Response, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(string(data))), Request: r}, nil
}

func scopeTestTransport(t *testing.T, head, config string, files []*github.CommitFile, fallback commandOriginTransport) commandOriginTransport {
	t.Helper()
	id := fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("blob %d%c%s", len(config), 0, config))))
	treeID := strings.Repeat("a", 40)
	return func(r *http.Request) (*http.Response, error) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/git/commits/"+head):
			return scopeTestResponse(r, 200, github.Commit{SHA: &head, Tree: &github.Tree{SHA: &treeID}})
		case strings.HasSuffix(r.URL.Path, "/git/trees/"+treeID):
			return scopeTestResponse(r, 200, github.Tree{SHA: &treeID, Truncated: github.Bool(false), Entries: []*github.TreeEntry{{Path: github.String("digger.yml"), Mode: github.String("100644"), Type: github.String("blob"), SHA: &id, Size: github.Int(len(config))}}})
		case strings.HasSuffix(r.URL.Path, "/git/blobs/"+id):
			return scopeTestResponse(r, 200, github.Blob{SHA: &id, Size: github.Int(len(config)), Encoding: github.String("base64"), Content: github.String(base64.StdEncoding.EncodeToString([]byte(config)))})
		case strings.HasSuffix(r.URL.Path, "/pulls/2/files"):
			return scopeTestResponse(r, 200, files)
		case strings.HasSuffix(r.URL.Path, "/reactions"), strings.Contains(r.URL.Path, "/compare/"):
			return scopeTestResponse(r, 200, map[string]any{})
		case strings.HasSuffix(r.URL.Path, "/teams"), strings.HasSuffix(r.URL.Path, "/reviews"):
			return scopeTestResponse(r, 200, []string{})
		default:
			return fallback(r)
		}
	}
}

func TestPlanContextParityAtWebhookLockBoundary(t *testing.T) {
	prProjects := []string{"deployment", "direct-peer", "modules", "old-path", "shared", "sibling"}
	commentProjects := []string{"direct-peer", "modules", "old-path", "release-child", "shared", "sibling"}
	softProjects := []string{"direct-peer", "modules", "old-path"}
	for _, test := range []struct {
		action, selector          string
		allowDraft, soft, reverse bool
		expected                  []string
	}{
		{"opened", "", false, false, false, prProjects},
		{"reopened", "", false, false, false, prProjects},
		{"synchronize", "", false, false, false, prProjects},
		{"ready_for_review", "", false, false, false, prProjects},
		{"ready_for_review", "", true, false, false, prProjects},
		{"", "", false, false, false, commentProjects},
		{"ready_for_review", "", false, false, true, prProjects},
		{"", "", false, false, true, commentProjects},
		{"", "sibling", false, false, false, []string{"sibling"}},
		{"ready_for_review", "", false, true, false, softProjects},
		{"", "", false, true, false, softProjects},
	} {
		t.Run(fmt.Sprintf("%s/%s/drafts-%t/soft-%t/reverse-%t", test.action, test.selector, test.allowDraft, test.soft, test.reverse), func(t *testing.T) {
			t.Setenv("DIGGER_DUPLICATE_COMMAND_WINDOW", "0")
			h := newPullRequestHeadHarness(t)
			config := scopeParityYAML
			if test.reverse {
				entries := strings.Split(config, "\n- name:")
				slices.Reverse(entries[1:])
				config = strings.Join(entries, "\n- name:")
			}
			config = fmt.Sprintf("allow_draft_prs: %t\n%s", test.allowDraft, config)
			if test.soft {
				config = "dependency_configuration: {mode: soft}\n" + config
			}
			h.cloneURL, h.headSha = commandPipelineCheckout(t, config)
			repo, pr := scopeTestPR(h.headSha)
			repo.ID = github.Int64(71) // Match the signed webhook and its current-PR response.
			files := []*github.CommitFile{
				{Filename: github.String("shared/network/main.tf"), Status: github.String("modified")},
				{Filename: github.String("elsewhere/moved.tf"), PreviousFilename: github.String("previous/file.tf"), Status: github.String("renamed")},
				{Filename: github.String("stacks/peer/main.tf"), Status: github.String("modified")},
				{Filename: github.String("stacks/release-root/main.tf"), Status: github.String("modified")},
			}
			if test.reverse {
				slices.Reverse(files)
			}
			pr.ChangedFiles = github.Int(len(files))
			transport := scopeTestTransport(t, h.headSha, config, files, h.respond)
			h.provider = utils.DiggerGithubClientMockProvider{MockedHTTPClient: &http.Client{Transport: transport}}
			trigger := "pull_request_plan"
			if test.action == "" {
				trigger = "comment_plan"
			}
			pr.Draft = github.Bool(test.action == "ready_for_review")
			got, err := evaluatePlanContextScope(t.Context(), github.NewClient(h.provider.MockedHTTPClient), repo, pr, trigger, test.action, test.selector)
			require.NoError(t, err)
			require.Equal(t, test.expected, got.Projects)
			if test.action != "" {
				h.send(test.action, h.headSha, false) // Actual post-Ready provider state.
			} else {
				var event github.IssueCommentEvent
				require.NoError(t, json.Unmarshal([]byte(issueCommentPayload), &event))
				event.Repo = repo
				event.Repo.CloneURL = github.String(h.cloneURL)
				event.Installation.ID = github.Int64(77)
				comment := "digger plan"
				if test.selector != "" {
					comment += " -p " + test.selector
				}
				event.Comment.Body = &comment
				require.NoError(t, handleIssueCommentEvent(t.Context(), h.provider, &event, h.ci, 1, nil))
				waitRejectionWebhook(t)
			}
			var resources []string
			require.NoError(t, models.DB.GormDB.Model(&models.DiggerLock{}).Where("lock_id = ? AND organisation_id = ?", 2, h.orgID).Order("resource").Pluck("resource", &resources).Error)
			if test.allowDraft {
				require.Empty(t, resources)
				require.False(t, got.TriggerApplicable)
				require.Equal(t, "draft_updates_already_plan", got.SuppressionReason)
				return
			}
			require.True(t, got.TriggerApplicable)
			var want []string
			for _, name := range got.Projects {
				want = append(want, "owner/repo#"+name)
			}
			require.Equal(t, want, resources)
		})
	}
}

func TestPlanContextScopeInputFailures(t *testing.T) {
	repo, pr := scopeTestPR(staleSha)
	eval := func(config string, files []string, trigger, action, selector string) (*planContextScopeResult, error) {
		return planScopeFromConfig(t.Context(), []byte(config), files, repo, pr, trigger, action, selector, nil)
	}
	for _, tt := range []struct{ yaml, reason string }{
		{"generate_projects: {}", "unsupported_generated_configuration"},
		{"projects: [null]", "unsupported_configuration"},
		{"projects: [{name: one, dir: dev, include_patterns: ['{x,{y,z}}']}]", "unsupported_match_pattern"},
		{"projects:\n" + strings.Repeat("- name: many\n", 513), "scope_budget_exceeded"},
	} {
		_, err := eval(tt.yaml, nil, "comment_plan", "", "")
		require.EqualError(t, err, tt.reason)
	}
	t.Setenv("DIGGER_CONFIG_REPO_CACHE_ENABLED", "1")
	_, err := eval("generate_projects: {}", nil, "comment_plan", "", "")
	require.EqualError(t, err, "unsupported_cached_configuration")
	empty, err := eval(scopeParityYAML, []string{"readme"}, "comment_plan", "", "")
	require.NoError(t, err)
	require.NotNil(t, empty.Projects)
	require.Empty(t, empty.Projects)
	_, err = eval(scopeParityYAML, []string{"readme"}, "comment_plan", "", "missing")
	require.EqualError(t, err, "selector_not_impacted")
	_, err = eval(scopeParityYAML, nil, "pull_request_plan", "converted_to_draft", "")
	require.EqualError(t, err, "unsupported_trigger")
	var config strings.Builder
	config.WriteString("projects:\n")
	for i := 0; i < 100; i++ {
		fmt.Fprintf(&config, "- {name: p%03d, dir: dev, terragrunt: true}\n", i)
	}
	got, err := eval(config.String(), []string{"dev/main.tf"}, "comment_plan", "", "")
	require.NoError(t, err)
	require.Len(t, got.Projects, 100)
	require.True(t, slices.IsSorted(got.Projects))
}

func TestPlanContextConvergingDependencyScope(t *testing.T) {
	projects := []string{
		"- {name: alpha, dir: alpha}",
		"- {name: beta, dir: beta}",
		"- {name: child, dir: child, depends_on: [beta]}",
		"- {name: shared, dir: shared, depends_on: [alpha, beta, child]}",
		"- {name: grandchild, dir: grandchild, depends_on: [child]}",
		"- {name: other, dir: other}",
	}
	repo, pr := scopeTestPR(staleSha)
	for _, tt := range []struct {
		files    []string
		selector string
		want     []string
	}{
		{[]string{"alpha/x"}, "", []string{"alpha", "shared"}},
		{[]string{"other/x"}, "", []string{"other"}},
		{[]string{"alpha/x", "beta/x"}, "", []string{"alpha", "beta", "child", "grandchild", "shared"}},
		{[]string{"alpha/x", "beta/x"}, "shared", []string{"shared"}},
	} {
		for range 2 {
			config := []byte("projects:\n" + strings.Join(projects, "\n"))
			got, err := planScopeFromConfig(t.Context(), config, tt.files, repo, pr, "comment_plan", "", tt.selector, nil)
			require.NoError(t, err)
			require.Equal(t, tt.want, got.Projects)
			slices.Reverse(projects)
			slices.Reverse(tt.files)
		}
	}
}
