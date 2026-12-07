package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-github/v61/github"
	"github.com/stretchr/testify/require"
)

func TestPlanContextFilesRequireCompletePagination(t *testing.T) {
	for _, tc := range []struct {
		fault string
		want  string
	}{
		{"", ""}, {"missing_page", "scope_inputs_unavailable"}, {"duplicate", "scope_inputs_unavailable"}, {"jump", "scope_inputs_unavailable"},
		{"missing_name", "scope_inputs_unavailable"}, {"missing_previous", "scope_inputs_unavailable"}, {"provider", "scope_inputs_unavailable"},
		{"count", "scope_inputs_unavailable"}, {"too_many", "scope_budget_exceeded"},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			deadline, _ := ctx.Deadline()
			_, pr := scopeTestPR(staleSha)
			pr.ChangedFiles = github.Int(101)
			if tc.fault == "too_many" {
				pr.ChangedFiles = github.Int(3001)
			}
			if tc.fault == "count" {
				pr.ChangedFiles = nil
			}
			calls := 0
			client := github.NewClient(&http.Client{Transport: commandOriginTransport(func(r *http.Request) (*http.Response, error) {
				gotDeadline, ok := r.Context().Deadline()
				require.True(t, ok)
				require.Equal(t, deadline, gotDeadline)
				require.Equal(t, "GET", r.Method)
				calls++
				page, err := strconv.Atoi(r.URL.Query().Get("page"))
				require.NoError(t, err)
				row := func(i int) *github.CommitFile {
					return &github.CommitFile{Filename: github.String(fmt.Sprintf("file%d", i)), Status: github.String("modified")}
				}
				files := []*github.CommitFile{row(100)}
				if page == 1 {
					files = nil
					for i := 0; i < 100; i++ {
						files = append(files, row(i))
					}
				} else {
					switch tc.fault {
					case "duplicate":
						files[0] = row(0)
					case "missing_name":
						files[0].Filename = nil
					case "missing_previous":
						files[0].Status = github.String("renamed")
					case "provider":
						return scopeTestResponse(r, 503, map[string]string{"message": "failure"})
					}
				}
				resp, err := scopeTestResponse(r, 200, files)
				if page == 1 && tc.fault != "missing_page" {
					next := 2
					if tc.fault == "jump" {
						next = 3
					}
					resp.Header.Set("Link", fmt.Sprintf(`<https://api.github.com/repos/owner/repo/pulls/2/files?page=%d>; rel="next"`, next))
				}
				return resp, err
			})})
			files, err := planContextFiles(ctx, client, "owner", "repo", pr)
			if tc.want != "" {
				require.EqualError(t, err, tc.want)
				require.Nil(t, files)
				if tc.fault == "count" || tc.fault == "too_many" {
					require.Zero(t, calls)
				}
				return
			}
			require.NoError(t, err)
			require.Len(t, files, 101)
			require.Equal(t, 2, calls)
		})
	}
}

func TestPlanContextConfigVerifiesObjectIdentity(t *testing.T) {
	for _, tc := range []struct{ fault, want string }{
		{"truncated", "scope_budget_exceeded"}, {"sha_moved", "scope_inputs_unavailable"}, {"incomplete_tree", "scope_inputs_unavailable"},
		{"config_conflict", "unsupported_configuration"}, {"symlink", "unsupported_configuration"}, {"oversize", "scope_budget_exceeded"},
		{"wrong_bytes", "scope_inputs_unavailable"}, {"truncated_blob", "scope_inputs_unavailable"}, {"no_config", "unsupported_configuration"},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			standard := scopeTestTransport(t, staleSha, scopeParityYAML, nil, func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
			client := github.NewClient(&http.Client{Transport: commandOriginTransport(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, "GET", r.Method)
				resp, err := standard(r)
				require.NoError(t, err)
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				resp.Body.Close()
				if strings.Contains(r.URL.Path, "/trees/") {
					var tree github.Tree
					require.NoError(t, json.Unmarshal(body, &tree))
					switch tc.fault {
					case "truncated":
						tree.Truncated = github.Bool(true)
					case "sha_moved":
						tree.SHA = github.String(staleSha)
					case "incomplete_tree":
						tree.Truncated = nil
					case "config_conflict":
						tree.Entries = append(tree.Entries, &github.TreeEntry{Path: github.String("digger.yaml")})
					case "symlink":
						tree.Entries[0].Mode = github.String("120000")
					case "oversize":
						tree.Entries[0].Size = github.Int(planContextMaxConfigBytes + 1)
					case "no_config":
						tree.Entries[0].Path = github.String("readme")
					}
					return scopeTestResponse(r, 200, tree)
				}
				if strings.Contains(r.URL.Path, "/blobs/") {
					var blob github.Blob
					require.NoError(t, json.Unmarshal(body, &blob))
					if tc.fault == "wrong_bytes" {
						blob.Content = github.String(strings.Replace(blob.GetContent(), blob.GetContent()[:4], "QUJD", 1))
					}
					if tc.fault == "truncated_blob" {
						blob.Content = github.String("")
					}
					return scopeTestResponse(r, 200, blob)
				}
				resp.Body = io.NopCloser(strings.NewReader(string(body)))
				return resp, nil
			})})
			_, data, err := planContextConfig(t.Context(), client, "owner", "repo", staleSha)
			require.EqualError(t, err, tc.want)
			require.Nil(t, data)
		})
	}
}

func TestPlanContextFingerprintBindsInputs(t *testing.T) {
	repo, pr := scopeTestPR(staleSha)
	files := []*github.CommitFile{{Filename: github.String("a"), Status: github.String("modified")}, {Filename: github.String("b"), Status: github.String("modified")}}
	read := func(config, trigger, action string) string {
		transport := scopeTestTransport(t, staleSha, config, files, func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
		result, err := evaluatePlanContextScope(t.Context(), github.NewClient(&http.Client{Transport: transport}), repo, pr, trigger, action, "")
		require.NoError(t, err)
		require.Len(t, result.ConfigDigest, 64)
		return result.Fingerprint
	}
	base := read(scopeParityYAML, "comment_plan", "")
	slices.Reverse(files)
	require.Equal(t, base, read(scopeParityYAML, "comment_plan", ""))
	require.NotEqual(t, base, read("# revision\n"+scopeParityYAML, "comment_plan", ""))
	require.NotEqual(t, base, read(scopeParityYAML, "pull_request_plan", "opened"))
	pr.Base.Ref = github.String("release")
	require.NotEqual(t, base, read(scopeParityYAML, "comment_plan", ""))
	pr.Base.Ref = github.String("main")
	pr.Labels = []*github.Label{{Name: github.String("digger:force")}}
	require.NotEqual(t, base, read(scopeParityYAML, "comment_plan", ""))
	pr.Labels = nil
	files[1].Filename = github.String("c")
	require.NotEqual(t, base, read(scopeParityYAML, "comment_plan", ""))
}

func TestPlanContextResponseBudgetAtEveryProviderRead(t *testing.T) {
	for _, endpoint := range []string{"/files", "/commits/", "/trees/", "/blobs/"} {
		t.Run(endpoint, func(t *testing.T) {
			repo, pr := scopeTestPR(staleSha)
			pr.ChangedFiles = github.Int(0)
			standard := scopeTestTransport(t, staleSha, scopeParityYAML, []*github.CommitFile{}, func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
			client := github.NewClient(&http.Client{Transport: commandOriginTransport(func(r *http.Request) (*http.Response, error) {
				if strings.Contains(r.URL.Path, endpoint) {
					return nil, errPlanContextResponseBudget
				}
				return standard(r)
			})})
			result, err := evaluatePlanContextScope(t.Context(), client, repo, pr, "comment_plan", "", "")
			require.Nil(t, result)
			require.EqualError(t, err, "scope_budget_exceeded")
		})
	}
}
