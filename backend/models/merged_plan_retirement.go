package models

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// A retirement covers future admission of the named creation on every head.
// GitHub's issue_comment creation does not identify the command's original head.
type MergedPlanSource struct {
	RepositoryID    int64     `json:"repository_id"`
	AppID           int64     `json:"app_id"`
	InstallationID  int64     `json:"installation_id"`
	BodySHA256      string    `json:"body_sha256"`
	SourceCreatedAt time.Time `json:"source_created_at"`
}

type MergedPlanRetirement struct {
	MergedPlanSource
	Version          int                 `json:"version"`
	Kind             string              `json:"kind"`
	Reason           string              `json:"reason"`
	Command          string              `json:"command"`
	RedeliveryFenced bool                `json:"redelivery_fenced"`
	SettlementState  string              `json:"settlement_state"`
	PriorWork        MergedPlanPriorWork `json:"prior_work" gorm:"serializer:json"`
	PriorExecution   string              `json:"prior_execution"`
	RepoFullName     string              `json:"repo_full_name"`
	PRNumber         int                 `json:"pr_number"`
	SourceCommentID  int64               `json:"source_comment_id"`
	MergedHeadSHA    string              `json:"merged_head_sha"`
	MergeCommitSHA   string              `json:"merge_commit_sha"`
	RetiredAt        time.Time           `json:"retired_at"`
}

// Preserve the original observations, including evidence that could not be
// disclosed or exceeded the sample limit. A later purge cannot clear a hold.
type MergedPlanPriorWork struct {
	BatchIDs          []string `json:"batch_ids"`
	InventoryComplete bool     `json:"inventory_complete"`
	ProjectLockHeld   bool     `json:"project_lock_held"`
}

type MergedPlanConflict struct {
	Reason string `json:"reason"`
}

func (e *MergedPlanConflict) Error() string { return e.Reason }

// Return only a fence for the repository and active installation that created
// it. The API resolves the caller's organisation before selecting repo.
func (db *Database) mergedPlanRetirement(orgID, repoID uint, repoName string, pr int, comment int64) (*MergedPlanRetirement, error) {
	var r MergedPlanRetirement
	result := db.GormDB.Raw(`SELECT d.repository_id, d.app_id, d.installation_id, d.body_sha256, d.source_created_at,
        d.repo_full_name, d.pr_number, d.source_comment_id, d.merged_head_sha, d.merge_commit_sha, d.retired_at, d.prior_work
        FROM command_decisions d WHERE d.version=3 AND d.organisation_id=? AND d.repo_id=?
        AND d.repo_full_name=? AND d.pr_number=? AND d.source_comment_id=?
        AND EXISTS (SELECT 1 `+activeCommandRepo+` AND r.id=d.repo_id AND r.organisation_id=d.organisation_id
          AND r.repo_full_name=d.repo_full_name AND r.github_app_id=d.app_id AND r.github_app_installation_id=d.installation_id
          AND NOT EXISTS (SELECT 1 FROM github_app_installation_links other
            WHERE other.github_installation_id=d.installation_id AND other.organisation_id IS DISTINCT FROM d.organisation_id
            AND other.status=? AND other.deleted_at IS NULL))`, orgID, repoID, repoName, pr, comment,
		GithubAppInstallActive, GithubAppInstallationLinkActive, GithubAppInstallationLinkActive).Scan(&r)
	if result.Error != nil || result.RowsAffected == 0 {
		return nil, result.Error
	}
	r.Version, r.Kind, r.Reason, r.Command = 1, "merged_plan_comment_retirement", "merged_pr", "plan"
	r.RedeliveryFenced, r.PriorExecution = true, "unknown"
	r.SettlementState = "prior_work_requires_review"
	if r.PriorWork.InventoryComplete && !r.PriorWork.ProjectLockHeld && r.PriorWork.BatchIDs != nil && len(r.PriorWork.BatchIDs) == 0 {
		r.SettlementState = "clear"
	}
	r.SourceCreatedAt, r.RetiredAt = r.SourceCreatedAt.UTC(), r.RetiredAt.UTC()
	return &r, nil
}

// RetireMergedPlan competes with the mandatory source admission used by .nes.15.
// Existing decisions and origins win. An unattributed batch on this PR could be
// the original command, even if its aggregate says it has already stopped.
func (db *Database) RetireMergedPlan(ctx context.Context, externalID, orgSource string, binding PlanContextBinding, r MergedPlanRetirement, actor string) (*MergedPlanRetirement, error) {
	var receipt *MergedPlanRetirement
	err := db.WithRepositoryPRLocks(ctx, binding.FullName, 10*time.Second, func(tx *Database) error {
		current, err := tx.PlanContextBinding(ctx, externalID, orgSource, binding.RepoID)
		if err != nil {
			return err
		}
		if binding != current || binding.FullName != r.RepoFullName || binding.AppID != r.AppID || binding.InstallationID != r.InstallationID {
			return ErrPlanContextBinding
		}
		read := func() (*MergedPlanRetirement, error) {
			return tx.mergedPlanRetirement(binding.OrganisationID, binding.RepoID, binding.FullName, r.PRNumber, r.SourceCommentID)
		}
		receipt, err = read()
		if err != nil {
			return err
		}
		if receipt != nil {
			if receipt.RepositoryID != r.RepositoryID || receipt.BodySHA256 != r.BodySHA256 ||
				!receipt.SourceCreatedAt.Equal(r.SourceCreatedAt) ||
				receipt.MergedHeadSHA != r.MergedHeadSHA || receipt.MergeCommitSHA != r.MergeCommitSHA {
				return &MergedPlanConflict{Reason: "source_changed"}
			}
			return nil
		}
		var outsideEpoch bool
		if err := tx.GormDB.Raw(`SELECT NOT EXISTS (SELECT 1 FROM command_rejection_epoch
            WHERE id=1 AND ? < plan_installed_at)`, r.SourceCreatedAt).Scan(&outsideEpoch).Error; err != nil {
			return err
		}
		if outsideEpoch {
			return &MergedPlanConflict{Reason: "outside_plan_capture_epoch"}
		}

		priorWork, err := tx.mergedPlanPriorWork(binding, r)
		if err != nil {
			return err
		}
		observed, err := json.Marshal(priorWork)
		if err != nil {
			return err
		}
		// Keep a previously accepted source even if its origin was never
		// sealed, is outside the current installation, or has since been removed.
		result := tx.GormDB.Exec(`INSERT INTO command_decisions
            (repository_id,source_comment_id,version,organisation_id,repo_id,repo_full_name,pr_number,
             body_sha256,source_created_at,app_id,installation_id,merged_head_sha,merge_commit_sha,retired_at,retired_by,prior_work)
            SELECT ?,?,3,?,?,?,?,?,?,?,?,?,?,clock_timestamp(),?,?::jsonb
            WHERE NOT EXISTS (SELECT 1 FROM batch_command_origins WHERE repository_id=? AND source_comment_id=?)
            ON CONFLICT DO NOTHING`, r.RepositoryID, r.SourceCommentID, binding.OrganisationID, binding.RepoID,
			binding.FullName, r.PRNumber, r.BodySHA256, r.SourceCreatedAt, r.AppID, r.InstallationID, r.MergedHeadSHA, r.MergeCommitSHA, actor, string(observed),
			r.RepositoryID, r.SourceCommentID)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return &MergedPlanConflict{Reason: "source_already_decided"}
		}
		receipt, err = read()
		if err == nil && receipt == nil {
			return errors.New("could not read newly fenced source")
		}
		return err
	})
	return receipt, err
}

// mergedPlanPriorWork samples every batch that could belong to this historical
// source. Only a matching origin for a different comment rules a batch out.
func (db *Database) mergedPlanPriorWork(binding PlanContextBinding, r MergedPlanRetirement) (MergedPlanPriorWork, error) {
	priorWork := MergedPlanPriorWork{BatchIDs: []string{}, InventoryComplete: true}
	if err := db.GormDB.Raw(`SELECT EXISTS (SELECT 1 FROM digger_locks
            WHERE deleted_at IS NULL AND lock_id=? AND starts_with(resource, ?))`,
		r.PRNumber, binding.FullName+"#").Scan(&priorWork.ProjectLockHeld).Error; err != nil {
		return MergedPlanPriorWork{}, err
	}

	var rows []struct {
		ID             string
		InstallationID int64
	}
	// Include soft-deleted batches. Missing origin and foreign/mismatched
	// origins cannot identify a different command. Return at most 20 sample IDs.
	err := db.GormDB.Raw(`SELECT b.id::text AS id, b.github_installation_id AS installation_id FROM digger_batches b WHERE b.repo_full_name=? AND b.pr_number=?
            AND NOT EXISTS (SELECT 1 FROM batch_command_origins o WHERE o.batch_id::text=b.id
                AND o.repository_id=? AND o.repo_full_name=b.repo_full_name AND o.pr_number=b.pr_number
                AND o.github_installation_id=b.github_installation_id AND o.commit_sha=b.commit_sha
                AND o.source_comment_id>0 AND o.source_comment_id<>? AND o.github_installation_id=?) ORDER BY b.id LIMIT 21`,
		binding.FullName, r.PRNumber, r.RepositoryID, r.SourceCommentID, binding.InstallationID).Scan(&rows).Error
	if err != nil {
		return MergedPlanPriorWork{}, err
	}
	for i, row := range rows {
		if i == 20 || row.InstallationID != binding.InstallationID {
			priorWork.InventoryComplete = false
			continue
		}
		priorWork.BatchIDs = append(priorWork.BatchIDs, row.ID)
	}
	return priorWork, nil
}
