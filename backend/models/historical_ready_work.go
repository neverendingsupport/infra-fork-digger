package models

import (
	"context"
	"database/sql"

	"github.com/diggerhq/digger/libs/scheduler"

	"gorm.io/gorm"
)

const historicalReadyBatchLimit = 20

type HistoricalReadyBatch struct {
	ID        string                      `json:"batch_id"`
	CommitSHA string                      `json:"commit_sha"`
	BatchType scheduler.DiggerCommand     `json:"batch_type"`
	Status    scheduler.DiggerBatchStatus `json:"status"`
	Deleted   bool                        `json:"deleted"`
}

type HistoricalReadyLock struct {
	ID       uint   `json:"row_id"`
	Resource string `json:"resource"`
}

// HistoricalReadyWork is a physical database observation, not a source
// attribution or a guarantee that no other work ever occurred.
type HistoricalReadyWork struct {
	WithinInventoryLimits  bool                   `json:"within_inventory_limits"`
	OtherInstallationFound bool                   `json:"other_installation_found"`
	Batches                []HistoricalReadyBatch `json:"batches"`
	Jobs                   []ReadyPlanJob         `json:"jobs"`
	Locks                  []HistoricalReadyLock  `json:"project_locks"`
}

// ReadHistoricalReadyWork includes zero-job or deleted batches and jobs and
// hashes of newer revisions. Locks are associated with the PR, not a head.
func (db *Database) ReadHistoricalReadyWork(ctx context.Context, binding PlanContextBinding, pr int) (HistoricalReadyWork, error) {
	work := HistoricalReadyWork{
		WithinInventoryLimits: true,
		Batches:               make([]HistoricalReadyBatch, 0),
		Jobs:                  make([]ReadyPlanJob, 0),
		Locks:                 make([]HistoricalReadyLock, 0),
	}
	err := db.GormDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`
			SELECT EXISTS (SELECT 1 FROM digger_batches WHERE repo_full_name = ? AND pr_number = ?
				AND vcs = ? AND github_installation_id IS DISTINCT FROM ?)`,
			binding.FullName, pr, DiggerVCSGithub, binding.InstallationID,
		).Scan(&work.OtherInstallationFound).Error; err != nil {
			return err
		}
		if err := tx.Raw(`
			SELECT CAST(id AS text) AS id, COALESCE(commit_sha, '') AS commit_sha, batch_type, status,
				deleted_at IS NOT NULL AS deleted
			FROM digger_batches WHERE repo_full_name = ? AND pr_number = ?
				AND vcs = ? AND github_installation_id = ?
			ORDER BY id LIMIT ?`,
			binding.FullName, pr, DiggerVCSGithub, binding.InstallationID, historicalReadyBatchLimit+1,
		).Scan(&work.Batches).Error; err != nil {
			return err
		}
		if len(work.Batches) > historicalReadyBatchLimit {
			work.Batches = work.Batches[:historicalReadyBatchLimit]
			work.WithinInventoryLimits = false
		}
		if len(work.Batches) != 0 {
			ids := make([]string, 0, len(work.Batches))
			for _, batch := range work.Batches {
				ids = append(ids, batch.ID)
			}
			if err := tx.Unscoped().Model(&DiggerJob{}).Select(readyPlanJobColumns).
				Where("batch_id IN ?", ids).Order("batch_id, digger_job_id").Limit(MaxPlanContextLockResources + 1).
				Scan(&work.Jobs).Error; err != nil {
				return err
			}
			if len(work.Jobs) > MaxPlanContextLockResources {
				work.Jobs = work.Jobs[:MaxPlanContextLockResources]
				work.WithinInventoryLimits = false
			}
			normalizeReadyPlanCheckIDs(work.Jobs)
		}
		if err := tx.Raw(`
			SELECT id, resource FROM digger_locks
			WHERE deleted_at IS NULL AND organisation_id = ? AND lock_id = ? AND substr(resource, 1, length(?)) = ?
			ORDER BY id LIMIT ?`,
			binding.OrganisationID, pr, binding.FullName+"#", binding.FullName+"#", MaxPlanContextLockResources+1,
		).Scan(&work.Locks).Error; err != nil {
			return err
		}
		if len(work.Locks) > MaxPlanContextLockResources {
			work.Locks = work.Locks[:MaxPlanContextLockResources]
			work.WithinInventoryLimits = false
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return work, err
}
