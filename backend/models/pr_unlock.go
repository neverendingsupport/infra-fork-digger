package models

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"path"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/diggerhq/digger/backend/config"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

var ErrPRUnlockChanged = errors.New("PR lock ownership or job state changed during cleanup")
var ErrPRUnlockWorkUnverified = errors.New("could not establish that the PR's provider work has stopped")

// PRUnlockScope identifies one Digger installation's repository and PR.
// A nil Projects releases all of its locks. A non-nil list is an exact selector.
type PRUnlockScope struct {
	OrganisationID uint
	InstallationID int64
	Repo           string
	Number         int
	Projects       []string
	LockIDs        []uint
}

// PRUnlockRun is the minimum stored workflow identity required to check a job.
type PRUnlockRun struct {
	BatchID         string
	JobID           uint
	Project         string
	WorkflowRunID   int64
	WorkflowAttempt int64
	HeadSHA         string
	WorkflowPath    string
}

// PRUnlockSnapshot binds current owned rows and all native PR jobs to the
// subsequent short commit. It contains no token or serialized job content.
type PRUnlockSnapshot struct {
	Locks   []DiggerLock
	Batches []string
	Runs    []PRUnlockRun
	jobs    []prUnlockJob
	tokens  []prUnlockToken
}

type prUnlockToken struct {
	id          uint
	fingerprint [32]byte
}

type prUnlockJob struct {
	DiggerJobID                     string
	WorkflowDispatchStartedAt       *time.Time
	WorkflowRunUrl                  *string
	DependencyRetiredAt             *time.Time
	DependencyRetirementOperationID *uuid.UUID
	DispatchProtocolVersion         int
	DependencyFailureJobID          string
	ID                              uint
	BatchID                         string
	ProjectName                     string
	Status                          scheduler.DiggerJobStatus
	WorkflowRunID                   int64
	WorkflowRunAttempt              int64
	WorkflowFile                    string
	ProtectedWorkflowCommit         string
	CallbackRevision                int64
}

func scopedPRLocks(db *gorm.DB, scope PRUnlockScope) *gorm.DB {
	prefix := scope.Repo + "#"
	query := db.Where("organisation_id = ? AND lock_id = ? AND substr(resource, 1, ?) = ?",
		scope.OrganisationID, scope.Number, len(prefix), prefix)
	if scope.Projects != nil {
		resources := make([]string, 0, len(scope.Projects))
		for _, project := range scope.Projects {
			resources = append(resources, prefix+project)
		}
		query = query.Where("resource IN ?", resources)
	}
	if scope.LockIDs != nil {
		query = query.Where("id IN ?", scope.LockIDs)
	}
	return query
}

func (db *Database) HasPRUnlockRows(ctx context.Context, scope PRUnlockScope) (bool, error) {
	var ids []uint
	err := scopedPRLocks(db.GormDB.WithContext(ctx).Model(&DiggerLock{}), scope).Limit(1).Pluck("id", &ids).Error
	return len(ids) > 0, err
}

func (db *Database) ReadPRUnlock(ctx context.Context, scope PRUnlockScope) (*PRUnlockSnapshot, error) {
	read := db.GormDB.WithContext(ctx)
	snapshot, err := readPRUnlock(read, scope, false)
	if err != nil {
		return nil, err
	}
	ids := make([]uint, 0, len(snapshot.jobs))
	for _, job := range snapshot.jobs {
		if scope.Projects == nil || slices.Contains(scope.Projects, job.ProjectName) {
			ids = append(ids, job.ID)
		}
	}
	snapshot.tokens, err = boundPRUnlockJobTokens(read, scope.OrganisationID, ids)
	return snapshot, err
}

func (scope PRUnlockScope) valid() bool {
	return scope.OrganisationID != 0 && scope.InstallationID > 0 && scope.Number > 0 && scope.Repo != ""
}

func readPRUnlock(db *gorm.DB, scope PRUnlockScope, lock bool) (*PRUnlockSnapshot, error) {
	if !scope.valid() {
		return nil, ErrPRUnlockWorkUnverified
	}
	var linked []uint
	if err := db.Model(&GithubAppInstallationLink{}).
		Where("github_installation_id = ? AND status = ?", scope.InstallationID, GithubAppInstallationLinkActive).
		Limit(2).Pluck("organisation_id", &linked).Error; err != nil {
		return nil, err
	}
	if len(linked) != 1 || linked[0] != scope.OrganisationID {
		return nil, ErrPRUnlockWorkUnverified
	}
	var snapshot PRUnlockSnapshot
	if err := scopedPRLocks(db, scope).Order("id").Find(&snapshot.Locks).Error; err != nil || len(snapshot.Locks) == 0 {
		return &snapshot, err
	}

	// Include soft-deleted provider work and previous installations with the
	// same recorded organisation. An unattributable legacy batch fails closed.
	installations := db.Unscoped().Model(&GithubAppInstallationLink{}).Select("github_installation_id").
		Where("organisation_id = ?", scope.OrganisationID)
	otherInstallations := db.Unscoped().Model(&GithubAppInstallationLink{}).Select("github_installation_id").
		Where("organisation_id <> ?", scope.OrganisationID)
	var batches []DiggerBatch
	query := db.Unscoped().Select("id", "commit_sha", "github_installation_id", "vcs").
		Where("repo_full_name = ? AND pr_number = ?", scope.Repo, scope.Number).
		Where("github_installation_id IN (?) OR github_installation_id NOT IN (?)", installations, otherInstallations).
		Order("id")
	if lock {
		query = query.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	if err := query.Find(&batches).Error; err != nil {
		return nil, err
	}
	heads := make(map[string]string, len(batches))
	for _, batch := range batches {
		if batch.VCS != DiggerVCSGithub || batch.GithubInstallationId != scope.InstallationID {
			return nil, ErrPRUnlockWorkUnverified
		}
		batchID := batch.ID.String()
		snapshot.Batches = append(snapshot.Batches, batchID)
		heads[batchID] = batch.CommitSha
	}
	if len(heads) == 0 {
		return &snapshot, nil
	}

	query = db.Unscoped().Model(&DiggerJob{}).
		Select("id", "batch_id", "project_name", "status", "workflow_run_id", "workflow_run_attempt", "workflow_file", "protected_workflow_commit", "callback_revision",
			"digger_job_id", "workflow_dispatch_started_at", "workflow_run_url", "dependency_retired_at",
			"dependency_retirement_operation_id", "dispatch_protocol_version", "dependency_failure_job_id").
		Where("batch_id IN ?", snapshot.Batches).Order("batch_id, id")
	if lock {
		query = query.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	if err := query.Find(&snapshot.jobs).Error; err != nil {
		return nil, err
	}
	withJobs := make(map[string]struct{}, len(heads))
	var neverDispatched []string
	for _, job := range snapshot.jobs {
		withJobs[job.BatchID] = struct{}{}
		// A retired job that never dispatched can't be running, whether a
		// failed prerequisite or the PR's close retired it.
		if job.Status == scheduler.DiggerJobFailed && job.DependencyRetirementOperationID == nil &&
			job.DependencyRetiredAt != nil && job.DispatchProtocolVersion == 1 &&
			!jobHasExecutionEvidence(DiggerJob{WorkflowDispatchStartedAt: job.WorkflowDispatchStartedAt,
				WorkflowRunID: job.WorkflowRunID, WorkflowRunAttempt: job.WorkflowRunAttempt, WorkflowRunUrl: job.WorkflowRunUrl}) {
			neverDispatched = append(neverDispatched, job.DiggerJobID)
			continue
		}
		head, file := heads[job.BatchID], job.WorkflowFile
		if job.ProtectedWorkflowCommit != "" {
			head, file = job.ProtectedWorkflowCommit, config.SandboxWorkflowFile
		}
		if (job.Status != scheduler.DiggerJobSucceeded && job.Status != scheduler.DiggerJobFailed) ||
			job.WorkflowRunID <= 0 || job.WorkflowRunAttempt <= 0 || head == "" ||
			file == "" || path.Base(file) != file ||
			(!strings.HasSuffix(file, ".yml") && !strings.HasSuffix(file, ".yaml")) {
			return nil, ErrPRUnlockWorkUnverified
		}
		snapshot.Runs = append(snapshot.Runs, PRUnlockRun{
			BatchID: job.BatchID, JobID: job.ID, Project: job.ProjectName, WorkflowRunID: job.WorkflowRunID,
			WorkflowAttempt: job.WorkflowRunAttempt, HeadSHA: head, WorkflowPath: ".github/workflows/" + file,
		})
	}
	if len(neverDispatched) > 0 {
		var linked int64
		err := db.Unscoped().Model(&GithubDiggerJobLink{}).Where("digger_job_id IN ?", neverDispatched).
			Where("github_job_id <> 0 OR github_workflow_run_id <> 0").Count(&linked).Error
		if err != nil {
			return nil, err
		}
		if linked > 0 {
			return nil, ErrPRUnlockWorkUnverified
		}
	}
	if len(withJobs) != len(heads) {
		return nil, ErrPRUnlockWorkUnverified
	}

	return &snapshot, nil
}

// CommitPRUnlock rechecks the observed rows, fences the old CLI capabilities,
// and releases precisely the original owned locks in one transaction.
func (db *Database) CommitPRUnlock(ctx context.Context, timeout time.Duration, scope PRUnlockScope, observed *PRUnlockSnapshot) (int64, error) {
	if db.GormDB.Dialector.Name() != "postgres" || observed == nil {
		return 0, ErrPRUnlockWorkUnverified
	}
	if len(observed.Locks) == 0 {
		return 0, nil
	}
	var changed int64
	err := db.WithRepositoryPRLocks(ctx, scope.Repo, timeout, func(tx *Database) error {
		current, err := readPRUnlock(tx.GormDB, scope, true)
		if err != nil {
			return err
		}
		current.tokens = observed.tokens
		if !reflect.DeepEqual(current, observed) {
			return ErrPRUnlockChanged
		}
		if err := revokePRUnlockJobTokens(tx.GormDB, scope.OrganisationID, observed.tokens); err != nil {
			return err
		}

		ids := make([]uint, 0, len(current.Locks))
		for _, row := range current.Locks {
			ids = append(ids, row.ID)
		}
		result := scopedPRLocks(tx.GormDB, scope).Where("id IN ?", ids).Delete(&DiggerLock{})
		changed = result.RowsAffected
		if result.Error != nil {
			return result.Error
		}
		if changed != int64(len(ids)) {
			return ErrPRUnlockChanged
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return changed, nil
}

// DeletePRLocks deletes the PR's lock rows that scope selects.
func (db *Database) DeletePRLocks(ctx context.Context, timeout time.Duration, scope PRUnlockScope) (int64, error) {
	if !scope.valid() {
		return 0, ErrPRUnlockWorkUnverified
	}
	var released int64
	err := db.WithRepositoryPRLocks(ctx, scope.Repo, timeout, func(tx *Database) error {
		result := scopedPRLocks(tx.GormDB, scope).Delete(&DiggerLock{})
		released = result.RowsAffected
		return result.Error
	})
	return released, err
}

func boundPRUnlockJobTokens(db *gorm.DB, orgID uint, jobIDs []uint) ([]prUnlockToken, error) {
	if len(jobIDs) == 0 {
		return nil, nil
	}
	quiet := db.Session(&gorm.Session{Logger: logger.Default.LogMode(logger.Silent)})
	var jobs []DiggerJob
	if err := quiet.Unscoped().Select("id", "serialized_job_spec").Where("id IN ?", jobIDs).Find(&jobs).Error; err != nil {
		return nil, err
	}
	if len(jobs) != len(jobIDs) {
		return nil, ErrPRUnlockWorkUnverified
	}
	requested := make([]string, 0, len(jobs))
	expectedIDs := make(map[string]uint, len(jobs))
	for _, job := range jobs {
		var spec scheduler.JobJson
		if err := json.Unmarshal(job.SerializedJobSpec, &spec); err != nil {
			return nil, ErrPRUnlockWorkUnverified
		}
		raw, ok := strings.CutPrefix(spec.BackendJobToken, "cli:")
		id, err := uuid.Parse(raw)
		if !ok || err != nil || id.String() != raw {
			return nil, ErrPRUnlockWorkUnverified
		}
		if _, shared := expectedIDs[spec.BackendJobToken]; shared {
			return nil, ErrPRUnlockWorkUnverified
		}
		expectedIDs[spec.BackendJobToken] = job.ID
		requested = append(requested, spec.BackendJobToken)
	}

	// Count all uses in one scan. The bytea escape representation preserves
	// these ASCII fields and tolerates unrelated malformed legacy job specs.
	var bindings []struct {
		Value string
		JobID uint
	}
	err := quiet.Raw(`SELECT capability AS value, min(id) AS job_id FROM (
	    SELECT id, matched.token[1] AS capability
	    FROM digger_jobs
	    CROSS JOIN LATERAL regexp_matches(encode(serialized_job_spec, 'escape'),
	        '"backend_job_token"[[:space:]]*:[[:space:]]*"(cli:[a-f0-9-]{36})"', 'g') AS matched(token)
	) AS uniquely_bound
	WHERE capability IN ?
	GROUP BY capability HAVING count(*) = 1`, requested).Scan(&bindings).Error
	if err != nil {
		return nil, err
	}
	if len(bindings) != len(requested) {
		return nil, ErrPRUnlockWorkUnverified
	}
	for _, binding := range bindings {
		if expectedIDs[binding.Value] != binding.JobID {
			return nil, ErrPRUnlockWorkUnverified
		}
	}

	var tokens []JobToken
	if err := quiet.Where("value IN ?", requested).Find(&tokens).Error; err != nil {
		return nil, err
	}
	bound := make([]prUnlockToken, 0, len(tokens))
	seen := make(map[string]struct{}, len(tokens))
	for _, token := range tokens {
		if _, exists := seen[token.Value]; exists || token.OrganisationID != orgID || token.Type != CliJobAccessType {
			return nil, ErrPRUnlockWorkUnverified
		}
		seen[token.Value] = struct{}{}
		bound = append(bound, prUnlockToken{token.ID, sha256.Sum256([]byte(token.Value))})
	}
	slices.SortFunc(bound, func(a, b prUnlockToken) int { return cmp.Compare(a.id, b.id) })
	return bound, nil
}

func revokePRUnlockJobTokens(db *gorm.DB, orgID uint, expected []prUnlockToken) error {
	if len(expected) == 0 {
		return nil
	}
	quiet := db.Session(&gorm.Session{Logger: logger.Default.LogMode(logger.Silent)})
	byID := make(map[uint][32]byte, len(expected))
	ids := make([]uint, 0, len(expected))
	for _, token := range expected {
		byID[token.id] = token.fingerprint
		ids = append(ids, token.id)
	}
	var tokens []JobToken
	if err := quiet.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id IN ?", ids).
		Order("id").Find(&tokens).Error; err != nil {
		return err
	}
	for _, token := range tokens {
		if token.OrganisationID != orgID || token.Type != CliJobAccessType ||
			sha256.Sum256([]byte(token.Value)) != byID[token.ID] {
			return ErrPRUnlockChanged
		}
	}
	return quiet.Where("id IN ? AND organisation_id = ?", ids, orgID).Delete(&JobToken{}).Error
}
