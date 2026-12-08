package controllers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/gin-gonic/gin"
)

const historicalReadyDrainEvidenceEnv = "DIGGER_READY_OUTCOME_DRAIN_SHA256"

var historicalReadyDrainEvidenceSHA = regexp.MustCompile(`^[0-9a-f]{64}$`)

type readyOutcomeRequest struct {
	repoID         uint
	prNumber       int
	eventID        int64
	headSHA        string
	installationID int64
}

// RegisterReadyOutcomeAPI serves source-bound evidence, independently of the
// PR's current head or current project lock owners.
func (d DiggerController) RegisterReadyOutcomeAPI(repos *gin.RouterGroup, revision string) {
	repos.GET("/:repo_id/pulls/:pr_number/ready-outcomes/:ready_event_id", func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		request, err := parseReadyOutcomeRequest(c)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), planContextDeadline)
		defer cancel()
		cutover, err := readyPlanCutover(ctx, false)
		if err != nil || cutover.IsZero() || revision == "" || revision == "dev" {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "ready_outcomes_unavailable"})
			return
		}
		result, status, err := d.readReadyOutcome(ctx, request, cutover, revision,
			c.GetString(middleware.ORGANISATION_ID_KEY), c.GetString(middleware.ORGANISATION_SOURCE_KEY))
		if err != nil {
			c.JSON(status, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, result)
	})
}

func parseReadyOutcomeRequest(c *gin.Context) (readyOutcomeRequest, error) {
	repo, repoErr := strconv.ParseUint(c.Param("repo_id"), 10, 32)
	pr, prErr := strconv.ParseInt(c.Param("pr_number"), 10, 32)
	eventID, eventErr := strconv.ParseInt(c.Param("ready_event_id"), 10, 64)
	query, queryErr := url.ParseQuery(c.Request.URL.RawQuery)
	installation, installationErr := strconv.ParseInt(query.Get("installation_id"), 10, 64)
	head := query.Get("head_sha")
	if repoErr != nil || repo == 0 || prErr != nil || pr <= 0 || eventErr != nil || eventID <= 0 ||
		queryErr != nil || len(query) != 2 || len(query["head_sha"]) != 1 || len(query["installation_id"]) != 1 ||
		installationErr != nil || installation <= 0 || !readyPlanSHA.MatchString(head) {
		return readyOutcomeRequest{}, errors.New("invalid Ready outcome coordinates")
	}
	return readyOutcomeRequest{uint(repo), int(pr), eventID, head, installation}, nil
}

func (d DiggerController) readReadyOutcome(ctx context.Context, q readyOutcomeRequest, cutover time.Time, revision, org, orgSource string) (gin.H, int, error) {
	binding, err := models.DB.PlanContextBinding(ctx, org, orgSource, q.repoID)
	if errors.Is(err, models.ErrPlanContextBinding) || err == nil && binding.InstallationID != q.installationID {
		return nil, http.StatusNotFound, errors.New("ready_outcome_repository_not_found")
	}
	if err != nil {
		return nil, http.StatusServiceUnavailable, errors.New("ready_outcome_repository_unavailable")
	}
	attempt, err := models.DB.ReadReadyPlanAttempt(ctx, binding, q.prNumber, q.eventID)
	if err != nil {
		return nil, http.StatusServiceUnavailable, errors.New("ready_outcome_unavailable")
	}
	result := gin.H{
		"version": 1, "provider_revision": revision, "cutover_at": cutover,
		"digger_repo_id": binding.RepoID, "full_name": binding.FullName,
		"app_id": binding.AppID, "installation_id": binding.InstallationID,
		"pr_number": q.prNumber, "ready_event_id": q.eventID,
		"terminal_without_dispatch": false,
	}
	if attempt != nil {
		if attempt.HeadSHA != q.headSHA {
			return nil, http.StatusConflict, errors.New("ready_outcome_head_changed")
		}
		scopeComplete := len(attempt.Projects) > 0 && len(attempt.Projects) <= models.MaxPlanContextLockResources &&
			!slices.ContainsFunc(attempt.Projects, func(name string) bool { return !models.ValidPlanContextProjectName(name) })
		result["state"], result["attempt"], result["scope_complete"] = attempt.State, attempt, scopeComplete
		result["terminal_without_dispatch"] = attempt.State == models.ReadyPlanLockRejected && scopeComplete
		if !scopeComplete {
			attempt.Projects, attempt.ConflictingProject = nil, nil
		}
		if attempt.BatchID != nil {
			result["jobs_complete"] = false
			if scopeComplete {
				jobs, err := models.DB.ReadyPlanJobs(ctx, *attempt.BatchID)
				if err != nil && !errors.Is(err, models.ErrPlanContextLockLimit) {
					return nil, http.StatusServiceUnavailable, errors.New("ready_outcome_jobs_unavailable")
				}
				if err == nil {
					result["jobs"], result["jobs_complete"] = jobs, true
				}
			}
		}
		return result, http.StatusOK, nil
	}

	state, historical, err := d.classifyUnrecordedReady(ctx, binding, q, cutover)
	if err != nil {
		return nil, http.StatusServiceUnavailable, errors.New("ready_outcome_timeline_unavailable")
	}
	result["state"] = state
	if historical != nil {
		result["historical"] = historical
	}
	return result, http.StatusOK, nil
}

func (d DiggerController) classifyUnrecordedReady(ctx context.Context, binding models.PlanContextBinding, q readyOutcomeRequest, cutover time.Time) (string, gin.H, error) {
	owner, name, ok := strings.Cut(binding.FullName, "/")
	if !ok {
		return "", nil, fmt.Errorf("Ready outcome repository name is invalid")
	}
	client, _, err := d.GithubClientProvider.Get(binding.AppID, binding.InstallationID)
	if err != nil || client == nil {
		return "", nil, errors.New("Ready outcome GitHub read is unavailable")
	}
	events, err := readReadyTimeline(ctx, client, owner, name, q.prNumber)
	if err != nil {
		return "", nil, err
	}
	for _, event := range events {
		if event.GetEvent() == "ready_for_review" && event.GetID() == q.eventID {
			at := event.GetCreatedAt().Time
			if !at.IsZero() && at.Before(cutover) {
				return d.readHistoricalReady(ctx, binding, q, cutover, at, event.GetActor().GetID(), owner, name)
			}
			return "unrecorded", nil, nil
		}
	}
	return "occurrence_unverified", nil, nil
}

func (d DiggerController) readHistoricalReady(ctx context.Context, binding models.PlanContextBinding, q readyOutcomeRequest, cutover, readyAt time.Time, senderID int64, owner, name string) (string, gin.H, error) {
	drainEvidence := os.Getenv(historicalReadyDrainEvidenceEnv)
	if senderID <= 0 || !historicalReadyDrainEvidenceSHA.MatchString(drainEvidence) || !cutover.Before(time.Now()) {
		return "historical_unsupported", nil, nil
	}
	client, _, err := d.GithubClientProvider.Get(binding.AppID, binding.InstallationID)
	if err != nil || client == nil {
		return "", nil, errors.New("Historical Ready installation is unavailable")
	}
	repo, _, err := client.Repositories.Get(ctx, owner, name)
	if err != nil {
		return "", nil, err
	}
	pr, _, err := client.PullRequests.Get(ctx, owner, name, q.prNumber)
	if err != nil {
		return "", nil, err
	}
	closed := pr.GetClosedAt().Time
	merged := pr.GetMergedAt().Time
	head := pr.GetHead().GetSHA()
	if repo.GetID() <= 0 || repo.GetFullName() != binding.FullName ||
		pr.GetID() <= 0 || pr.GetNumber() != q.prNumber || pr.GetBase().GetRepo().GetID() != repo.GetID() ||
		pr.GetState() != "closed" || !pr.GetMerged() || !readyPlanSHA.MatchString(pr.GetMergeCommitSHA()) ||
		!readyPlanSHA.MatchString(head) || head == q.headSHA || !readyAt.Before(merged) ||
		closed.Before(merged) || !closed.Before(cutover) {
		return "historical_unsupported", nil, nil
	}
	work, err := models.DB.ReadHistoricalReadyWork(ctx, binding, q.prNumber)
	if err != nil {
		return "", nil, err
	}
	return "historical_closed_head_fenced", gin.H{
		"github_repository_id": repo.GetID(), "github_pull_request_id": pr.GetID(),
		"ready_at": readyAt, "sender_id": senderID, "merged_at": merged, "closed_at": closed,
		"requested_old_head_sha": q.headSHA, "merged_head_sha": head,
		"merge_commit_sha": pr.GetMergeCommitSHA(), "drain_evidence_sha256": drainEvidence,
		"future_delivery_fenced": true, "prior_execution": "unknown", "observed_work": work,
	}, nil
}
