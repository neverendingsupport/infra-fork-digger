package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/locking"
	"github.com/gin-gonic/gin"
)

const planContextDeadline = 10 * time.Second

type planContextRepository struct {
	RepoID         uint   `json:"digger_repo_id"`
	GithubID       int64  `json:"github_repository_id"`
	FullName       string `json:"full_name"`
	OrganisationID uint   `json:"organisation_id"`
	AppID          int64  `json:"app_id"`
	InstallationID int64  `json:"installation_id"`
	DefaultBranch  string `json:"default_branch"`
}

type planContextPR struct {
	Number  int    `json:"number"`
	HeadSHA string `json:"head_sha"`
	BaseSHA string `json:"base_sha"`
	BaseRef string `json:"base_ref"`
}

type planContextInputs struct {
	Trigger           string  `json:"trigger"`
	Action            string  `json:"action,omitempty"`
	Selector          *string `json:"project_selector"`
	Fingerprint       string  `json:"fingerprint"`
	ConfigIdentity    string  `json:"config_identity"`
	ConfigDigest      string  `json:"config_digest"`
	TriggerApplicable bool    `json:"trigger_applicable"`
	Suppression       string  `json:"suppression_reason,omitempty"`
}

type planContextProject struct {
	Name     string `json:"name"`
	Resource string `json:"resource"`
}

type planContextResponse struct {
	Version     int                   `json:"version"`
	Revision    string                `json:"provider_revision"`
	ObservedAt  time.Time             `json:"observed_at"`
	Repository  planContextRepository `json:"repository"`
	PullRequest planContextPR         `json:"pull_request"`
	Inputs      planContextInputs     `json:"inputs"`
	PlanScope   struct {
		Complete bool                 `json:"complete"`
		Meaning  string               `json:"meaning"`
		Projects []planContextProject `json:"projects"`
	} `json:"plan_scope"`
	Locking struct {
		Enabled bool                    `json:"enabled"`
		Scope   digger_config.LockScope `json:"scope"`
		Backend string                  `json:"backend"`
	} `json:"pr_locking"`
	Locks struct {
		Complete  bool                     `json:"complete"`
		Resources []models.PlanContextLock `json:"resources"`
	} `json:"locks"`
}

// RegisterPlanContextAPI serves current plan projects and stored PR locks.
// The database transaction ends before the final GitHub identity check.
func (d DiggerController) RegisterPlanContextAPI(repos *gin.RouterGroup, revision string) {
	repos.GET("/:repo_id/pulls/:pr_number/plan-context", func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(c.Request.Context(), planContextDeadline)
		defer cancel()
		q, err := readPlanContextRequest(c.Param("repo_id"), c.Param("pr_number"), c.Request.URL.RawQuery)
		if err != nil {
			writePlanContextError(c, q, err)
			return
		}
		body, err := d.readPlanContext(ctx, revision, q,
			c.GetString(middleware.ORGANISATION_ID_KEY), c.GetString(middleware.ORGANISATION_SOURCE_KEY))
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			writePlanContextError(c, q, err)
			return
		}
		slog.Info("Read pull request plan context", "repoId", q.repoID, "prNumber", q.pr, "trigger", q.trigger)
		c.Data(http.StatusOK, "application/json; charset=utf-8", body)
	})
}

func (d DiggerController) readPlanContext(ctx context.Context, revision string, q planContextRequest, orgID, orgSource string) ([]byte, error) {
	if revision == "" || revision == "dev" {
		return nil, contextError(http.StatusServiceUnavailable, "provider_revision_unavailable")
	}
	binding, err := models.DB.PlanContextBinding(ctx, orgID, orgSource, q.repoID)
	if err != nil {
		return nil, err
	}
	g, err := planContextClients(ctx, d.GithubClientProvider, binding)
	if err != nil {
		return nil, err
	}
	repo, pr, generation, err := g.read(ctx, binding, q)
	if err != nil {
		return nil, err
	}
	scope, err := evaluatePlanContextScope(ctx, g.installation, repo, pr, q.trigger, q.action, q.selector)
	if err != nil {
		return nil, err
	}
	if q.fingerprint != "" && q.fingerprint != scope.Fingerprint {
		return nil, contextError(http.StatusConflict, "inputs_changed")
	}

	keys := append(slices.Clone(scope.Projects), q.extra...)
	slices.Sort(keys)
	locks, err := models.DB.PlanContextLocks(ctx, orgID, orgSource, binding, slices.Compact(keys))
	observed := time.Now().UTC()
	if err != nil {
		return nil, err
	}
	if err = g.revalidate(ctx, binding, q, generation); err != nil {
		return nil, err
	}

	response := planContextResponse{
		Version:    1,
		Revision:   revision,
		ObservedAt: observed,
		Repository: planContextRepository{
			RepoID: binding.RepoID, GithubID: generation.GithubID,
			FullName: binding.FullName, DefaultBranch: generation.DefaultBranch,
			OrganisationID: binding.OrganisationID, AppID: binding.AppID,
			InstallationID: binding.InstallationID,
		},
		PullRequest: planContextPR{
			Number: q.pr, HeadSHA: generation.HeadSHA,
			BaseSHA: generation.BaseSHA, BaseRef: generation.BaseRef,
		},
		Inputs: planContextInputs{
			Trigger: q.trigger, Action: q.action, Fingerprint: scope.Fingerprint,
			ConfigIdentity: scope.ConfigIdentity, ConfigDigest: scope.ConfigDigest,
			TriggerApplicable: scope.TriggerApplicable, Suppression: scope.SuppressionReason,
		},
	}
	if q.selector != "" {
		response.Inputs.Selector = &q.selector
	}
	response.PlanScope.Projects = make([]planContextProject, 0, len(scope.Projects))
	for _, project := range scope.Projects {
		response.PlanScope.Projects = append(response.PlanScope.Projects, planContextProject{
			Name: project, Resource: locking.ProjectLockResource(binding.FullName, project),
		})
	}
	response.PlanScope.Complete = true
	response.PlanScope.Meaning = "project_lock_candidates"
	response.Locking.Enabled = scope.LockingEnabled
	response.Locking.Scope = scope.LockScope
	response.Locking.Backend = "backend_db"
	response.Locks.Complete = true
	response.Locks.Resources = locks
	body, err := json.Marshal(response)
	if err != nil {
		return nil, err
	}
	if len(body) > 1<<20 {
		return nil, contextError(http.StatusRequestEntityTooLarge, "response_budget_exceeded")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return body, nil
}

func writePlanContextError(c *gin.Context, q planContextRequest, err error) {
	status, reason := http.StatusServiceUnavailable, "observation_unavailable"
	var failure *planContextScopeError
	switch {
	case errors.As(err, &failure):
		status, reason = failure.Status, failure.Reason
	case errors.Is(err, models.ErrPlanContextBinding):
		status, reason = http.StatusNotFound, "repository_binding_unavailable"
	case errors.Is(err, models.ErrPlanContextLockLimit):
		status, reason = http.StatusRequestEntityTooLarge, "scope_budget_exceeded"
	case errors.Is(err, models.ErrPlanContextLockScope):
		status, reason = http.StatusUnprocessableEntity, "unsupported_project"
	case errors.Is(err, context.DeadlineExceeded):
		reason = "observation_deadline"
	}
	safeReason := strings.ReplaceAll(strings.ReplaceAll(reason, "\r", ""), "\n", "")
	slog.Info("Pull request plan context unavailable", "repoId", q.repoID, "prNumber", q.pr, "reason", safeReason)
	c.AbortWithStatusJSON(status, gin.H{"version": 1, "reason": reason})
}
