package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/gin-gonic/gin"
)

const markerUUID = `[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`

// Infrabot appended these markers to the original comment. GitHub supplies
// the observed merged head, which may have changed since the plan.
var historicalRecoveryPlan = regexp.MustCompile(`^digger plan\n\n<!-- infrabot:digger-plan-recovery claim=` +
	markerUUID + ` blocker=[1-9][0-9]*` +
	` trigger-comment=[1-9][0-9]* head=[0-9a-f]{40} -->$`)

var historicalBundlePlan = regexp.MustCompile(`^digger plan\n\n<!-- infrabot:bundle-plan:` +
	markerUUID + `:[0-9a-f]{40}:` + markerUUID + ` -->$`)

// Keep repeated selectors confined to the historical retirement verifier.
var historicalMultiProjectPlan = regexp.MustCompile(`^\s*(?i:digger plan)(?:[ 	]+-p[ 	]+[a-zA-Z0-9_.-]+){2,}\s*$`)

func historicalPlanBody(body string) bool {
	return qualifiedPlan.MatchString(body) || historicalMultiProjectPlan.MatchString(body) ||
		historicalRecoveryPlan.MatchString(body) || historicalBundlePlan.MatchString(body)
}

type mergedPlanRequest struct {
	Version int `json:"version"`
	models.MergedPlanSource
}

// RetireMergedPlanApi binds the retained source to GitHub before competing for
// admission. It requires the internal operator credential and a qualified deployment.
func (d DiggerController) RetireMergedPlanApi(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	repo, repoErr := strconv.ParseUint(c.Param("repo_id"), 10, 32)
	pr, prErr := strconv.ParseInt(c.Param("pr_number"), 10, 32)
	comment, commentErr := strconv.ParseInt(c.Param("comment_id"), 10, 64)
	actor := c.GetString(middleware.USER_ID_KEY)
	var request mergedPlanRequest
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	dec := json.NewDecoder(c.Request.Body)
	dec.DisallowUnknownFields()
	if repoErr != nil || prErr != nil || commentErr != nil || repo == 0 || pr <= 0 || comment <= 0 || strings.TrimSpace(actor) == "" || len(actor) > 128 ||
		dec.Decode(&request) != nil || dec.Decode(&struct{}{}) != io.EOF || request.Version != 1 ||
		request.RepositoryID <= 0 || request.AppID <= 0 || request.InstallationID <= 0 || !planContextHex(request.BodySHA256, 64) || request.SourceCreatedAt.IsZero() {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"reason": "invalid_source_request"})
		return
	}
	if os.Getenv("DIGGER_MERGED_PLAN_RETIREMENT_ENABLED") != "true" {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"reason": "retirement_disabled"})
		return
	}
	log := slog.With("repo_id", repo, "pr", pr, "source_comment_id", comment)
	ctx, cancel := context.WithTimeout(c.Request.Context(), planContextDeadline)
	defer cancel()
	ext, scope := c.GetString(middleware.ORGANISATION_ID_KEY), c.GetString(middleware.ORGANISATION_SOURCE_KEY)
	binding, err := models.DB.PlanContextBinding(ctx, ext, scope, uint(repo))
	if err != nil {
		writeMergedPlanError(c, log, err)
		return
	}
	if binding.AppID != request.AppID || binding.InstallationID != request.InstallationID {
		writeMergedPlanError(c, log, models.ErrPlanContextBinding)
		return
	}
	clients, err := planContextClients(ctx, d.GithubClientProvider, binding)
	if err != nil {
		writeMergedPlanError(c, log, err)
		return
	}
	r, err := verifyMergedPlanSource(ctx, clients, binding, int(pr), comment, request.MergedPlanSource)
	if err != nil {
		writeMergedPlanError(c, log, err)
		return
	}
	receipt, err := models.DB.RetireMergedPlan(ctx, ext, scope, binding, r, actor)
	if err != nil {
		writeMergedPlanError(c, log, err)
		return
	}
	log.Info("digger.plan.source_retired")
	c.JSON(http.StatusOK, gin.H{"command_retirement": receipt})
}

func verifyMergedPlanSource(ctx context.Context, g planContextGitHub, b models.PlanContextBinding, pr int, commentID int64, source models.MergedPlanSource) (models.MergedPlanRetirement, error) {
	var r models.MergedPlanRetirement
	owner, name, _ := strings.Cut(b.FullName, "/")
	install, _, err := g.app.Apps.FindRepositoryInstallation(ctx, owner, name)
	if err != nil {
		return r, planContextProviderError(err)
	}
	installedAt := install.GetCreatedAt()
	if install.GetID() != b.InstallationID || install.GetAppID() != b.AppID || install.SuspendedAt != nil || install.GetAccount().GetID() <= 0 ||
		installedAt.IsZero() || installedAt.After(source.SourceCreatedAt) {
		return r, models.ErrPlanContextBinding
	}
	pull, _, err := g.installation.PullRequests.Get(ctx, owner, name, pr)
	if err != nil {
		return r, planContextProviderError(err)
	}
	repo := pull.GetBase().GetRepo()
	if repo.GetID() != source.RepositoryID || repo.GetFullName() != b.FullName ||
		repo.GetOwner().GetID() != install.GetAccount().GetID() || pull.GetNumber() != pr || !pull.GetMerged() || pull.GetState() != "closed" ||
		pull.MergedAt == nil || !planContextHex(pull.GetHead().GetSHA(), 40) || !planContextHex(pull.GetMergeCommitSHA(), 40) {
		return r, &models.MergedPlanConflict{Reason: "merged_pull_identity_unverified"}
	}
	comment, _, err := g.installation.Issues.GetComment(ctx, owner, name, commentID)
	if err != nil {
		return r, planContextProviderError(err)
	}
	sum := sha256.Sum256([]byte(comment.GetBody()))
	issueURL := g.installation.BaseURL.JoinPath("repos", owner, name, "issues", strconv.Itoa(pr))
	if comment.GetID() != commentID || comment.GetIssueURL() != issueURL.String() || !historicalPlanBody(comment.GetBody()) ||
		hex.EncodeToString(sum[:]) != source.BodySHA256 || comment.CreatedAt == nil || comment.UpdatedAt == nil ||
		!comment.CreatedAt.Equal(*comment.UpdatedAt) || !comment.CreatedAt.Time.Equal(source.SourceCreatedAt) || comment.CreatedAt.After(pull.MergedAt.Time) {
		return r, &models.MergedPlanConflict{Reason: "original_plan_creation_unverified"}
	}
	return models.MergedPlanRetirement{
		MergedPlanSource: source, RepoFullName: b.FullName, PRNumber: pr, SourceCommentID: commentID,
		MergedHeadSHA: pull.GetHead().GetSHA(), MergeCommitSHA: pull.GetMergeCommitSHA(),
	}, nil
}

func writeMergedPlanError(c *gin.Context, log *slog.Logger, err error) {
	var conflict *models.MergedPlanConflict
	var provider *planContextScopeError
	switch {
	case errors.As(err, &conflict):
		c.AbortWithStatusJSON(http.StatusConflict, conflict)
	case errors.Is(err, models.ErrPlanContextBinding):
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"reason": "repository_binding_unavailable"})
	case errors.As(err, &provider):
		c.AbortWithStatusJSON(provider.Status, gin.H{"reason": provider.Reason})
	default:
		log.Warn("digger.plan.retirement_unavailable", "reason", "internal_error")
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"reason": "retirement_unavailable"})
	}
}
