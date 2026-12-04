package models

import (
	"context"
	"errors"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrGithubRepositoryBindingConflict = errors.New("GitHub repository binding absent, stale or ambiguous")

// RestoreGithubRepositoryOwnership records verified GitHub metadata without
// changing installation links, projects, or an existing active repository.
func (db *Database) RestoreGithubRepositoryOwnership(ctx context.Context, repo Repo) (uint, error) {
	var id uint
	err := db.GormDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		lock := clause.Locking{Strength: "UPDATE"}
		var links []GithubAppInstallationLink
		if err := tx.Clauses(lock).Where(
			"github_installation_id = ? AND status = ?", repo.GithubAppInstallationId, GithubAppInstallationLinkActive,
		).Find(&links).Error; err != nil {
			return err
		}
		if len(links) != 1 || links[0].OrganisationId != repo.OrganisationID {
			return ErrGithubRepositoryBindingConflict
		}

		var installations []GithubAppInstallation
		if err := tx.Clauses(lock).Where(
			"github_installation_id = ? AND repo = ? AND status = ?",
			repo.GithubAppInstallationId, repo.RepoFullName, GithubAppInstallActive,
		).Find(&installations).Error; err != nil {
			return err
		}
		if len(installations) != 1 || installations[0].GithubAppId != repo.GithubAppId {
			return ErrGithubRepositoryBindingConflict
		}

		// Check both the callback's canonical key and the existing UI name.
		// Two distinct GitHub names can map to the same dash-separated name.
		var existing []Repo
		if err := tx.Unscoped().Clauses(lock).Where(
			"organisation_id = ? AND (LOWER(repo_full_name) = ? OR LOWER(name) = ?)",
			repo.OrganisationID, strings.ToLower(repo.RepoFullName), strings.ToLower(repo.Name),
		).Find(&existing).Error; err != nil {
			return err
		}
		if len(existing) == 0 {
			if err := tx.Create(&repo).Error; err != nil {
				return err
			}
			id = repo.ID
			return nil
		}
		if len(existing) != 1 || existing[0].RepoFullName != repo.RepoFullName || existing[0].Name != repo.Name ||
			existing[0].VCS != DiggerVCSGithub || existing[0].GithubAppId != repo.GithubAppId ||
			existing[0].GithubAppInstallationId != repo.GithubAppInstallationId {
			return ErrGithubRepositoryBindingConflict
		}
		prior := existing[0]
		id = prior.ID
		if !prior.DeletedAt.Valid {
			return nil
		}
		return tx.Unscoped().Model(&prior).Updates(map[string]any{
			"deleted_at": nil, "default_branch": repo.DefaultBranch, "clone_url": repo.CloneUrl, "repo_url": repo.RepoUrl,
		}).Error
	})
	return id, err
}
