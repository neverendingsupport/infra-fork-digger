package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"

	backendconfig "github.com/diggerhq/digger/backend/config"
	"github.com/diggerhq/digger/libs/ci/generic"
	ghci "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/google/go-github/v61/github"
)

const (
	planContextMaxProjects      = 512
	planContextMaxPatternChecks = 1_000_000
	planContextMaxEdges         = 1024
)

type planContextScopeResult struct {
	Projects                                  []string
	LockingEnabled                            bool
	Fingerprint, ConfigIdentity, ConfigDigest string
	TriggerApplicable                         bool
	SuppressionReason                         string
}

func evaluatePlanContextScope(ctx context.Context, client *github.Client, repo *github.Repository, pr *github.PullRequest, trigger, action, selector string) (*planContextScopeResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, scopeUnavailable()
	}
	if pr.GetState() != "open" || pr.GetMerged() || (pr.GetHead().GetRepo().GetID() != repo.GetID()) {
		return nil, scopeUnsupported("unsupported_pull_request")
	}
	if os.Getenv("DIGGER_FILENAME") != "" || (trigger == "comment_plan" && os.Getenv("DIGGER_GENERATION_ENABLED") == "1") {
		return nil, scopeUnsupported("unsupported_configuration")
	}
	files, err := planContextFiles(ctx, client, repo.GetOwner().GetLogin(), repo.GetName(), pr)
	if err != nil {
		return nil, err
	}
	id, raw, err := planContextConfig(ctx, client, repo.GetOwner().GetLogin(), repo.GetName(), pr.GetHead().GetSHA())
	if err != nil {
		return nil, err
	}

	labels := make([]string, 0, len(pr.Labels))
	for _, label := range pr.Labels {
		if label.GetName() == "" {
			return nil, scopeUnavailable()
		}
		labels = append(labels, label.GetName())
	}
	slices.Sort(labels)
	slices.Sort(files)
	result, err := planScopeFromConfig(ctx, raw, files, repo, pr, trigger, action, selector, labels)
	if err != nil {
		return nil, err
	}
	result.ConfigIdentity = id
	result.ConfigDigest = fmt.Sprintf("%x", sha256.Sum256(raw))
	data, err := json.Marshal([]any{
		1, repo.GetID(), repo.GetFullName(), repo.GetDefaultBranch(), pr.GetNumber(), pr.GetHead().GetSHA(), pr.GetHead().GetRef(),
		pr.GetBase().GetSHA(), pr.GetBase().GetRef(), pr.GetDraft(), labels, pr.GetChangedFiles(), files, id, result.ConfigDigest,
		trigger, action, selector, result.Projects, result.TriggerApplicable, result.SuppressionReason,
	})
	if err != nil || ctx.Err() != nil {
		return nil, scopeUnavailable()
	}
	digest := sha256.Sum256(data)
	result.Fingerprint = hex.EncodeToString(digest[:])
	return result, nil
}

// All matching and dependency expansion is shared with the webhook handlers.
// Explicit Terragrunt projects are static. Only generate_projects consumes
// the cached Atlantis configuration or inspects/executes checkout contents.
func planScopeFromConfig(ctx context.Context, raw []byte, files []string, repo *github.Repository, pr *github.PullRequest, trigger, action, selector string, labels []string) (result *planContextScopeResult, err error) {
	// The legacy converter and path matcher panic on some malformed YAML
	// shapes and globs. Never turn either into an empty verified scope.
	defer func() {
		if recover() != nil {
			result = nil
			err = scopeUnsupported("unsupported_configuration")
		}
	}()
	if len(raw) > planContextMaxConfigBytes {
		return nil, scopeBudget()
	}
	yml, err := digger_config.LoadDiggerConfigYamlFromString(string(raw))
	if err != nil {
		return nil, scopeUnsupported("unsupported_configuration")
	}
	if yml.GenerateProjectsConfig != nil {
		if os.Getenv("DIGGER_CONFIG_REPO_CACHE_ENABLED") == "1" && !slices.Contains(labels, "digger:no-cache") {
			return nil, scopeUnsupported("unsupported_cached_configuration")
		}
		return nil, scopeUnsupported("unsupported_generated_configuration")
	}
	if len(yml.Projects) > planContextMaxProjects {
		return nil, scopeBudget()
	}
	if yml.GitTimeout != nil && int64(*yml.GitTimeout) > math.MaxInt64/1_000_000_000 {
		return nil, scopeUnsupported("unsupported_configuration")
	}
	edges, patterns := 0, 0
	for _, p := range yml.Projects {
		if p == nil || p.Name == "" {
			return nil, scopeUnsupported("unsupported_configuration")
		}
		if len(p.Name) > 256 {
			return nil, scopeBudget()
		}
		edges += len(p.DependencyProjects)
		for _, group := range [][]string{{p.Dir}, p.IncludePatterns, p.ExcludePatterns} {
			for _, pattern := range group {
				cost, err := planContextGlobCost(pattern)
				if err != nil {
					return nil, err
				}
				patterns += cost
			}
		}
	}
	if edges > planContextMaxEdges || patterns*len(files) > planContextMaxPatternChecks {
		return nil, scopeBudget()
	}
	if err := digger_config.ValidateDiggerConfigYaml(yml, "plan-context"); err != nil {
		return nil, scopeUnsupported("unsupported_configuration")
	}
	cfg, graph, err := digger_config.ConvertDiggerYamlToConfig(yml)
	if err != nil || digger_config.ValidateDiggerConfig(cfg) != nil {
		return nil, scopeUnsupported("unsupported_configuration")
	}
	direct, _, err := cfg.GetModifiedProjectsContext(ctx, files)
	if err != nil {
		return nil, scopeUnavailable()
	}

	base, defaultBranch := pr.GetBase().GetRef(), repo.GetDefaultBranch()
	var prTarget *string
	switch trigger {
	case "pull_request_plan":
		if selector != "" || !slices.Contains([]string{"opened", "reopened", "synchronize", "ready_for_review"}, action) {
			return nil, scopeUnsupported("unsupported_trigger")
		}
		prTarget = &base
	case "comment_plan":
		if action != "" {
			return nil, scopeUnsupported("unsupported_trigger")
		}
	default:
		return nil, scopeUnsupported("unsupported_trigger")
	}
	if cfg.DependencyConfiguration.Mode == digger_config.DependencyConfigurationHard {
		seeds := direct
		if prTarget != nil {
			seeds = generic.FilterTargetBranchForImpactedProjects(seeds, defaultBranch, base)
		}
		uncertain, err := uncertainDependencyNames(ctx, cfg.Projects, seeds)
		if err != nil {
			return nil, scopeUnavailable()
		}
		for _, p := range cfg.Projects {
			if !uncertain[p.Name] {
				continue
			}
			// A selector validates its project before target-branch filtering.
			affectsSelection := selector != "" && p.Name == selector
			if prTarget == nil && selector == "" {
				affectsSelection = len(generic.FilterTargetBranchForImpactedProjects([]digger_config.Project{p}, defaultBranch, base)) != 0
			}
			if prTarget != nil || affectsSelection {
				return nil, scopeUnsupported("indeterminate_dependencies")
			}
		}
	}
	projects, err := generic.ExpandImpactedProjects(cfg, graph, direct, defaultBranch, prTarget)
	if err != nil {
		return nil, scopeUnsupported("unsupported_configuration")
	}
	result = &planContextScopeResult{Projects: make([]string, 0, len(projects)), LockingEnabled: cfg.PrLocks, TriggerApplicable: true}
	if prTarget == nil {
		comment := "digger plan"
		if selector != "" {
			comment += " -p " + selector
			parts := qualifiedPlan.FindStringSubmatch(comment)
			if len(parts) < 2 || parts[1] != selector {
				return nil, scopeUnsupported("unsupported_selector")
			}
		}
		projects, err = generic.CommentLockProjects(projects, comment, defaultBranch, base)
		if err != nil {
			return nil, scopeUnsupported("selector_not_impacted")
		}
	} else {
		// Ready's conditional projects are those that a PR update can plan,
		// even when draft updates already plan and Ready itself is suppressed.
		eventAction := action
		if action == "ready_for_review" && cfg.AllowDraftPRs {
			eventAction = "synchronize"
		}
		event := &github.PullRequestEvent{Action: &eventAction, Repo: repo, PullRequest: pr, Sender: &github.User{}}
		jobs, _, err := ghci.ConvertGithubPullRequestEventToJobs(event, projects, nil, *cfg, false)
		if err != nil || len(jobs) != len(projects) {
			return nil, scopeUnsupported("unsupported_workflow")
		}
		for _, job := range jobs {
			// The real handler determines the locking command from its first
			// job. Mixed actions or flags have no qualified v1 plan meaning.
			if !slices.Equal(job.Commands, []string{"digger plan"}) {
				return nil, scopeUnsupported("unsupported_workflow")
			}
		}
	}
	for _, p := range projects {
		result.Projects = append(result.Projects, p.Name)
	}
	slices.Sort(result.Projects)
	switch {
	case prTarget != nil && os.Getenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS") == "1":
		result.SuppressionReason = "pull_request_events_disabled"
	case prTarget != nil && action == "ready_for_review" && cfg.AllowDraftPRs:
		result.SuppressionReason = "draft_updates_already_plan"
	case action != "ready_for_review" && pr.GetDraft() && !cfg.AllowDraftPRs:
		result.SuppressionReason = "draft_pr"
	case (backendconfig.LimitByNumOfFilesChanged() && len(projects) > len(files)) || (len(projects) > backendconfig.MaxImpactedProjectsPerChange() && !slices.Contains(labels, "digger:force")):
		result.SuppressionReason = "project_limit"
	}
	result.TriggerApplicable = result.SuppressionReason == ""
	if ctx.Err() != nil {
		return nil, scopeUnavailable()
	}
	return result, nil
}

// Bound the number of alternative paths doublestar may try. Production uses
// multiple flat brace groups, such as {repos,properties}/{org1,org2}/*.yaml.
func planContextGlobCost(pattern string) (int, error) {
	if len(pattern) > 1024 || strings.Count(pattern, "**") > 4 {
		return 0, scopeBudget()
	}
	product, choices := 1, 0
	for _, r := range pattern {
		switch r {
		case '{':
			if choices != 0 {
				return 0, scopeUnsupported("unsupported_match_pattern")
			}
			choices = 1
		case ',':
			if choices > 0 {
				choices++
			}
		case '}':
			if choices == 0 {
				return 0, scopeUnsupported("unsupported_match_pattern")
			}
			product *= choices
			if product > 64 {
				return 0, scopeBudget()
			}
			choices = 0
		}
	}
	if choices != 0 {
		return 0, scopeUnsupported("unsupported_match_pattern")
	}
	return product, nil
}
