package controllers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/diggerhq/digger/backend/middleware"
	"github.com/diggerhq/digger/backend/models"
	"github.com/gin-gonic/gin"
	"github.com/google/go-github/v61/github"
	"gorm.io/gorm"
)

const repositoryReconciliationTarget = "DIGGER_RECONCILE_GITHUB_REPOSITORY"

type reconcileGithubRepositoryRequest struct {
	InstallationID int64  `json:"installation_id"`
	RepositoryID   int64  `json:"repository_id"`
	Repository     string `json:"repository"`
}

// ReconcileGithubRepositoryApi repairs only the repository named in the
// operator configuration after verifying the existing installation's access.
func (d DiggerController) ReconcileGithubRepositoryApi(c *gin.Context) {
	target := os.Getenv(repositoryReconciliationTarget)
	if target == "" {
		c.Status(http.StatusNotFound)
		return
	}
	var request reconcileGithubRepositoryRequest
	if c.ShouldBindJSON(&request) != nil || request.InstallationID <= 0 || request.RepositoryID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "installation, repository ID and repository are required"})
		return
	}
	if request.Repository != target {
		c.JSON(http.StatusForbidden, gin.H{"error": "repository is not the configured reconciliation target"})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 20*time.Second)
	defer cancel()
	db := models.DB.GormDB.WithContext(ctx)
	var link models.GithubAppInstallationLink
	err := db.Joins("Organisation").
		Where("github_app_installation_links.github_installation_id = ? AND github_app_installation_links.status = ?",
			request.InstallationID, models.GithubAppInstallationLinkActive).
		First(&link).Error
	if errors.Is(err, gorm.ErrRecordNotFound) ||
		(err == nil && (link.Organisation == nil || link.Organisation.ExternalId != c.GetString(middleware.ORGANISATION_ID_KEY) ||
			link.Organisation.ExternalSource != c.GetString(middleware.ORGANISATION_SOURCE_KEY))) {
		c.JSON(http.StatusForbidden, gin.H{"error": "installation is not linked to this organisation"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not verify the organisation link"})
		return
	}

	var membership models.GithubAppInstallation
	err = db.Where("github_installation_id = ? AND repo = ? AND status = ?",
		request.InstallationID, request.Repository, models.GithubAppInstallActive).First(&membership).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(http.StatusForbidden, gin.H{"error": "no active installation record for this repository"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not verify the installation record"})
		return
	}

	client, _, err := d.GithubClientProvider.Get(membership.GithubAppId, request.InstallationID)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "could not authenticate the GitHub installation"})
		return
	}
	repo, err := findInstalledGithubRepository(ctx, client, request)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "could not verify repository access with GitHub"})
		return
	}
	if repo == nil {
		c.JSON(http.StatusForbidden, gin.H{"error": "repository not available to the linked GitHub installation"})
		return
	}
	id, err := models.DB.RestoreGithubRepositoryOwnership(ctx, models.Repo{
		Name: strings.ReplaceAll(repo.GetFullName(), "/", "-"), RepoFullName: repo.GetFullName(),
		RepoOrganisation: repo.GetOwner().GetLogin(), RepoName: repo.GetName(), RepoUrl: repo.GetHTMLURL(),
		VCS: models.DiggerVCSGithub, OrganisationID: link.OrganisationId,
		GithubAppInstallationId: request.InstallationID, GithubAppId: membership.GithubAppId,
		DefaultBranch: repo.GetDefaultBranch(), CloneUrl: repo.GetCloneURL(),
		DiggerConfig: "\ngenerate_projects:\n include: \".\"\n",
	})
	switch {
	case errors.Is(err, models.ErrGithubRepositoryBindingConflict):
		c.JSON(http.StatusConflict, gin.H{"error": "repository ownership conflicts with existing metadata"})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not record repository ownership"})
	default:
		slog.Info("Reconciled GitHub repository ownership", "repoFullName", request.Repository, "repoId", id,
			"orgId", link.OrganisationId, "installationId", request.InstallationID)
		c.JSON(http.StatusOK, gin.H{"repo_id": id})
	}
}

// The installation-only list proves selection even for public repositories,
// unlike a GET of public repository metadata.
func findInstalledGithubRepository(ctx context.Context, client *github.Client, request reconcileGithubRepositoryRequest) (*github.Repository, error) {
	opts := &github.ListOptions{PerPage: 100}
	for page := 0; page < 20; page++ {
		repos, resp, err := client.Apps.ListRepos(ctx, opts)
		if err != nil {
			return nil, err
		}
		for _, repo := range repos.Repositories {
			if repo.GetID() == request.RepositoryID && repo.GetFullName() == request.Repository &&
				repo.GetDefaultBranch() != "" && repo.GetCloneURL() != "" && repo.GetHTMLURL() != "" &&
				repo.GetOwner().GetLogin()+"/"+repo.GetName() == request.Repository && !repo.GetArchived() && !repo.GetDisabled() {
				return repo, nil
			}
		}
		if resp.NextPage <= opts.Page {
			return nil, nil
		}
		opts.Page = resp.NextPage
	}
	return nil, fmt.Errorf("GitHub installation repository list exceeded page limit")
}
