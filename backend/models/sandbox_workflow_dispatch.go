package models

import (
	"context"
	"fmt"
)

// PrepareSandboxWorkflowDispatch records the binding before sending to GitHub.
// A lost dispatch response leaves a pending binding that cannot authorize a run.
func (db *Database) PrepareSandboxWorkflowDispatch(ctx context.Context, id uint, commit, blob, digest string) error {
	result := db.GormDB.WithContext(ctx).Exec(`
		UPDATE digger_jobs
		   SET protected_workflow_commit = ?, protected_workflow_blob = ?, protected_workflow_spec_digest = ?
		 WHERE id = ? AND deleted_at IS NULL AND workflow_dispatch_started_at IS NOT NULL
		   AND protected_workflow_commit = ''`, commit, blob, digest, id)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("protected dispatch binding could not be prepared")
	}
	return nil
}

func (db *Database) BindSandboxWorkflowRun(ctx context.Context, id uint, run int64) error {
	result := db.GormDB.WithContext(ctx).Exec(`
		UPDATE digger_jobs SET protected_workflow_run_id = ?
		 WHERE id = ? AND deleted_at IS NULL
		   AND protected_workflow_commit <> '' AND protected_workflow_run_id = 0`, run, id)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("protected dispatch run could not be bound")
	}
	return nil
}
