package models

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	ReadyPlanPending       = "pending"
	ReadyPlanLockRejected  = "rejected_lock"
	ReadyPlanBatchRecorded = "batch_recorded"
)

var ErrReadyPlanAttemptChanged = errors.New("Ready plan attempt changed")

// ReadyPlanCutover remains in force when a new writer restarts without its
// original environment. No provider effects can run before this read succeeds.
func (db *Database) ReadyPlanCutover(ctx context.Context) (time.Time, error) {
	var row struct{ CutoverAt time.Time }
	err := db.GormDB.WithContext(ctx).Table("ready_plan_protocol").Where("id = 1").Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return time.Time{}, nil
	}
	return row.CutoverAt.UTC(), err
}

// ActivateReadyPlanCutover installs the first configured boundary for all
// concurrent writers on this database. Later processes must agree with it.
func (db *Database) ActivateReadyPlanCutover(ctx context.Context, at time.Time) (time.Time, error) {
	if err := db.GormDB.WithContext(ctx).Exec(
		"INSERT INTO ready_plan_protocol (id, cutover_at) VALUES (1, ?) ON CONFLICT DO NOTHING", at,
	).Error; err != nil {
		return time.Time{}, err
	}
	return db.ReadyPlanCutover(ctx)
}

// ReadyPlanAttempt is the permanent owner of one verified GitHub Ready event.
// Pending includes interrupted observations and attempts with uncertain effects.
type ReadyPlanAttempt struct {
	RepositoryID       int64      `gorm:"primaryKey" json:"github_repository_id"`
	ReadyEventID       int64      `gorm:"primaryKey" json:"ready_event_id"`
	OrganisationID     uint       `json:"organisation_id"`
	RepoID             uint       `json:"digger_repo_id"`
	RepoFullName       string     `json:"full_name"`
	AppID              int64      `json:"app_id"`
	InstallationID     int64      `json:"installation_id"`
	DeliveryID         uuid.UUID  `gorm:"type:uuid" json:"delivery_id"`
	PRID               int64      `json:"github_pull_request_id"`
	PRNumber           int        `json:"pr_number"`
	SenderID           int64      `json:"sender_id"`
	ReadyAt            time.Time  `json:"ready_at"`
	HeadSHA            string     `json:"head_sha"`
	BaseSHA            string     `json:"base_sha"`
	BaseRef            string     `json:"base_ref"`
	ConfigSHA          *string    `json:"config_sha,omitempty"`
	ConfigDigest       *string    `json:"config_digest,omitempty"`
	Projects           []string   `gorm:"serializer:json;type:jsonb" json:"projects,omitempty"`
	LockHolderPR       *int       `json:"lock_holder_pr,omitempty"`
	ConflictingProject *string    `json:"conflicting_project,omitempty"`
	BatchID            *uuid.UUID `gorm:"type:uuid" json:"batch_id,omitempty"`
	State              string     `json:"state"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

// ClaimReadyPlanAttempt commits before the handler creates any plan effect.
// Neither another delivery of this occurrence nor a rewritten delivery can
// become its next writer. The original claim is never reclaimed.
func (db *Database) ClaimReadyPlanAttempt(ctx context.Context, attempt *ReadyPlanAttempt) (bool, error) {
	attempt.State = ReadyPlanPending
	result := db.GormDB.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(attempt)
	return result.RowsAffected == 1, result.Error
}

func (db *Database) readyPlanWriter(ctx context.Context, attempt *ReadyPlanAttempt) *gorm.DB {
	return db.GormDB.WithContext(ctx).Model(&ReadyPlanAttempt{}).Where(
		"repository_id = ? AND ready_event_id = ? AND delivery_id = ? AND state = ?",
		attempt.RepositoryID, attempt.ReadyEventID, attempt.DeliveryID, ReadyPlanPending,
	)
}

// SetReadyPlanScope saves the configuration and actual projects before locking.
func (db *Database) SetReadyPlanScope(ctx context.Context, attempt *ReadyPlanAttempt, configSHA, configDigest string, projects []string) error {
	projects = slices.Compact(slices.Sorted(slices.Values(projects)))
	if len(projects) == 0 || len(projects) > MaxPlanContextLockResources {
		return ErrPlanContextLockScope
	}
	for _, project := range projects {
		if !ValidPlanContextProjectName(project) {
			return ErrPlanContextLockScope
		}
	}
	body, err := json.Marshal(projects)
	if err != nil {
		return err
	}
	result := db.readyPlanWriter(ctx, attempt).Where("projects IS NULL").Updates(map[string]any{
		"config_sha": configSHA, "config_digest": configDigest, "projects": string(body),
	})
	return readyPlanUpdateResult(result)
}

// RecordReadyPlanRejection is called only after a typed project conflict and
// rollback of the all-or-nothing repository lock transaction.
func (db *Database) RecordReadyPlanRejection(ctx context.Context, attempt *ReadyPlanAttempt, project string, holder int) error {
	result := db.readyPlanWriter(ctx, attempt).Updates(map[string]any{
		"state": ReadyPlanLockRejected, "conflicting_project": project, "lock_holder_pr": holder,
	})
	return readyPlanUpdateResult(result)
}

// RecordReadyPlanBatch binds an exact created batch before dispatch is attempted.
func (db *Database) RecordReadyPlanBatch(ctx context.Context, attempt *ReadyPlanAttempt, batchID uuid.UUID) error {
	result := db.readyPlanWriter(ctx, attempt).Where(`
		EXISTS (SELECT 1 FROM digger_batches b WHERE b.id = ?
			AND b.deleted_at IS NULL AND b.repo_full_name = ready_plan_attempts.repo_full_name
			AND b.pr_number = ready_plan_attempts.pr_number AND b.commit_sha = ready_plan_attempts.head_sha
			AND b.github_installation_id = ready_plan_attempts.installation_id
			AND b.vcs = ? AND b.batch_type = ?)`,
		batchID, DiggerVCSGithub, scheduler.DiggerCommandPlan,
	).Updates(map[string]any{"batch_id": batchID, "state": ReadyPlanBatchRecorded})
	return readyPlanUpdateResult(result)
}

func readyPlanUpdateResult(result *gorm.DB) error {
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrReadyPlanAttemptChanged
	}
	return nil
}

// ReadReadyPlanAttempt distinguishes a missing ledger row from known work.
func (db *Database) ReadReadyPlanAttempt(ctx context.Context, binding PlanContextBinding, pr int, eventID int64) (*ReadyPlanAttempt, error) {
	var attempt ReadyPlanAttempt
	result := db.GormDB.WithContext(ctx).Where(
		"repo_id = ? AND organisation_id = ? AND app_id = ? AND installation_id = ? AND pr_number = ? AND ready_event_id = ?",
		binding.RepoID, binding.OrganisationID, binding.AppID, binding.InstallationID, pr, eventID,
	).Take(&attempt)
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if result.Error != nil {
		return nil, result.Error
	}
	return &attempt, nil
}

type ReadyPlanJob struct {
	BatchID     string                    `json:"batch_id,omitempty"`
	DiggerJobID string                    `json:"job_id"`
	ProjectName string                    `json:"project"`
	Status      scheduler.DiggerJobStatus `json:"status"`
}

// ReadyPlanJobs projects the observed jobs without exposing stored job specs.
// No job state here proves that a workflow is no longer dispatchable.
func (db *Database) ReadyPlanJobs(ctx context.Context, batchID uuid.UUID) ([]ReadyPlanJob, error) {
	jobs := make([]ReadyPlanJob, 0)
	err := db.GormDB.WithContext(ctx).Model(&DiggerJob{}).
		Select("digger_job_id", "project_name", "status").Where("batch_id = ?", batchID).
		Order("digger_job_id").Limit(MaxPlanContextLockResources + 1).Scan(&jobs).Error
	if err != nil {
		return nil, err
	}
	if len(jobs) > MaxPlanContextLockResources {
		return nil, ErrPlanContextLockLimit
	}
	return jobs, nil
}
