package controllers

import (
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"

	"github.com/diggerhq/digger/backend/models"
	"github.com/gin-gonic/gin"
)

// getCommandProvenance is the bounded opt-in projection of the existing jobs GET.
// Repository ownership has already been checked by GetJobsForRepoApi.
func getCommandProvenance(c *gin.Context, orgID uint, repo *models.Repo) {
	query, err := url.ParseQuery(c.Request.URL.RawQuery)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "invalid jobs query"})
		return
	}
	versions, includeRejection := query["command_rejection_version"]
	if includeRejection && (len(versions) != 1 || (versions[0] != "1" && versions[0] != "2")) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "command_rejection_version must be 1 or 2"})
		return
	}
	retirementVersions, includeRetirement := query["command_retirement_version"]
	if includeRetirement {
		c.Header("Cache-Control", "no-store")
	}
	if includeRetirement && (len(retirementVersions) != 1 || retirementVersions[0] != "1") {
		c.JSON(http.StatusBadRequest, gin.H{"error": "command_retirement_version must be 1"})
		return
	}
	protectedVersions, includeProtected := query["protected_workflow_version"]
	if includeProtected {
		c.Header("Cache-Control", "no-store")
		if len(protectedVersions) != 1 || protectedVersions[0] != "1" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "protected_workflow_version must be 1"})
			return
		}
	}
	if len(query["source_comment_id"]) != 1 || len(query["pr_number"]) != 1 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "one source_comment_id and pr_number are required"})
		return
	}
	commentID, commentErr := strconv.ParseInt(query.Get("source_comment_id"), 10, 64)
	pr, prErr := strconv.ParseInt(query.Get("pr_number"), 10, 32)
	if commentErr != nil || prErr != nil || commentID <= 0 || pr <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "source_comment_id and pr_number must be positive integers"})
		return
	}
	rejectionVersion, _ := strconv.Atoi(query.Get("command_rejection_version"))
	provenance, receipt, retirement, err := models.DB.GetCommandEvidenceWithOptions(orgID, repo, int(pr), commentID, models.CommandEvidenceOptions{
		RejectionVersion: rejectionVersion, IncludeRetirement: includeRetirement, IncludeProtectedWorkflow: includeProtected,
	})
	if errors.Is(err, models.ErrProvenanceTooLarge) {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "command execution history exceeds the evidence limit"})
		return
	}
	if err != nil {
		slog.Error("Could not read command provenance", "orgId", orgID,
			"repoFullName", repo.RepoFullName, "prNumber", pr, "commentId", commentID,
			"error", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not read command execution history"})
		return
	}
	slog.Info("Read command provenance", "orgId", orgID, "repoFullName", repo.RepoFullName,
		"prNumber", pr, "commentId", commentID)
	response := gin.H{"repo": repo.MapToJsonStruct(), "command_provenance": provenance}
	if includeRejection {
		response["command_rejection"] = receipt
	}
	if includeRetirement {
		response["command_retirement"] = retirement
	}
	c.JSON(http.StatusOK, response)
}
