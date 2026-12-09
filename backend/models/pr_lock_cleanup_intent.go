package models

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// PRLockCleanup records one immutable unlock authority and the rows it found.
// Only closes have a due time. Manual comment records prevent redelivery
// from capturing replacement locks, including locks reacquired by the same PR.
type PRLockCleanup struct {
	Key             string `gorm:"primaryKey"`
	OrganisationID  uint
	InstallationID  int64
	RepositoryID    int64
	SourceCommentID int64
	Repo            string
	DefaultBranch   string
	Number          int
	HeadSHA         string
	MergeSHA        string
	ClosedAt        *time.Time
	LockIDs         []byte
	Projects        []byte
	Attempt         int
	DueAt           *time.Time `gorm:"index:idx_pr_lock_cleanups_due_at"`
	CompletedAt     *time.Time
}

func (intent PRLockCleanup) Scope() (PRUnlockScope, error) {
	var ids []uint
	if err := json.Unmarshal(intent.LockIDs, &ids); err != nil || ids == nil {
		return PRUnlockScope{}, ErrPRUnlockWorkUnverified
	}
	var projects []string
	if err := json.Unmarshal(intent.Projects, &projects); err != nil {
		return PRUnlockScope{}, ErrPRUnlockWorkUnverified
	}
	return PRUnlockScope{
		OrganisationID: intent.OrganisationID, InstallationID: intent.InstallationID,
		Repo: intent.Repo, Number: intent.Number, LockIDs: ids, Projects: projects,
	}, nil
}

// RecordPRLockCleanup runs on the same PR session as admission. It preserves
// the first physical row set even when the handler receives the same source again.
func (db *Database) RecordPRLockCleanup(ctx context.Context, intent PRLockCleanup, scope PRUnlockScope) (*PRLockCleanup, error) {
	query := db.GormDB.WithContext(ctx)
	previous, err := db.GetPRLockCleanup(ctx, intent.Key)
	if err != nil || (previous != nil && (previous.LockIDs != nil || previous.CompletedAt != nil)) {
		return previous, err
	}
	ids := []uint{}
	if err := scopedPRLocks(query.Model(&DiggerLock{}), scope).Order("id").Pluck("id", &ids).Error; err != nil {
		return nil, err
	}
	intent.LockIDs, err = json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	intent.Projects, err = json.Marshal(scope.Projects)
	if err != nil {
		return nil, err
	}
	if previous != nil {
		err := query.Model(&PRLockCleanup{}).Where("key = ? AND lock_ids IS NULL AND completed_at IS NULL", intent.Key).
			Updates(map[string]any{"lock_ids": intent.LockIDs, "projects": intent.Projects}).Error
		if err != nil {
			return nil, err
		}
	} else if err := db.StagePRLockCleanup(ctx, intent); err != nil {
		return nil, err
	}
	return db.GetPRLockCleanup(ctx, intent.Key)
}

// StagePRLockCleanup persists a signed source without taking the PR work
// fence. Only an authorized fenced worker may bind it to physical rows.
func (db *Database) StagePRLockCleanup(ctx context.Context, intent PRLockCleanup) error {
	return db.GormDB.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&intent).Error
}

func (db *Database) GetPRLockCleanup(ctx context.Context, key string) (*PRLockCleanup, error) {
	var found PRLockCleanup
	err := db.GormDB.WithContext(ctx).First(&found, "key = ?", key).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	return &found, err
}

// DuePRLockCleanups is a bounded scan. A worker rereads each row while holding
// that PR's session before acting, so concurrent replicas can share the scan.
func (db *Database) DuePRLockCleanups(ctx context.Context, now time.Time, limit int) ([]PRLockCleanup, error) {
	var rows []PRLockCleanup
	err := db.GormDB.WithContext(ctx).Where("due_at <= ? AND completed_at IS NULL", now).
		Order("due_at, key").Limit(limit).Find(&rows).Error
	return rows, err
}

func (db *Database) FinishPRLockCleanup(ctx context.Context, key string, now time.Time) error {
	return db.GormDB.WithContext(ctx).Model(&PRLockCleanup{}).Where("key = ? AND completed_at IS NULL", key).
		Updates(map[string]any{"due_at": nil, "completed_at": now}).Error
}

func (db *Database) DeferPRLockCleanup(ctx context.Context, intent *PRLockCleanup, now time.Time) error {
	delay := min(15*time.Second*(1<<min(intent.Attempt, 6)), 5*time.Minute)
	return db.GormDB.WithContext(ctx).Model(&PRLockCleanup{}).
		Where("key = ? AND completed_at IS NULL", intent.Key).
		Updates(map[string]any{"due_at": now.Add(delay), "attempt": intent.Attempt + 1}).Error
}
