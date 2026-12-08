package models

import (
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/diggerhq/digger/libs/scheduler"
	"gorm.io/gorm"
)

// CommandProvenance describes a bounded, exhaustive query, not authorization to
// apply. Consumers must bind command creation to recovery, verify successful
// current-head jobs and live GitHub attempts, and recheck recovery at admission.
type CommandProvenance struct {
	Version  int                      `json:"version"`
	Complete bool                     `json:"complete"`
	Batches  []CommandProvenanceBatch `json:"batches"`
}

type CommandProvenanceBatch struct {
	BatchID          string                      `json:"batch_id"`
	Origin           CommandProvenanceOrigin     `json:"origin"`
	AggregateCheckID string                      `json:"aggregate_check_id"`
	ManifestComplete bool                        `json:"manifest_complete"`
	Status           scheduler.DiggerBatchStatus `json:"status"`
	Jobs             []CommandProvenanceJob      `json:"jobs"`
}

type CommandProvenanceOrigin struct {
	RepositoryID    int64                   `json:"repository_id"`
	RepoFullName    string                  `json:"repo_full_name"`
	PrNumber        int                     `json:"pr_number"`
	SourceCommentID int64                   `json:"source_comment_id"`
	BodySHA256      string                  `json:"body_sha256"`
	CommitSHA       string                  `json:"commit_sha"`
	Command         scheduler.DiggerCommand `json:"command"`
}

// ExecutionOutcome distinguishes qualified never-dispatched work from a legacy
// future-dispatch stop whose prior execution remains unknown.
// Readers must recognize the nested kind; numeric failure alone never grants
// historical settlement permission.
type ExecutionOutcome struct {
	ContractRevision  int                              `json:"contract_revision,omitempty"`
	Version           int                              `json:"version"`
	Kind              string                           `json:"kind"`
	Reason            string                           `json:"reason"`
	PrerequisiteJobID string                           `json:"prerequisite_job_id"`
	RetiredAt         time.Time                        `json:"retired_at"`
	DispatchFenced    bool                             `json:"dispatch_fenced"`
	PriorExecution    string                           `json:"prior_execution,omitempty"`
	RecoveryID        string                           `json:"recovery_id,omitempty"`
	FenceID           string                           `json:"fence_id,omitempty"`
	PlanSHA256        string                           `json:"plan_sha256,omitempty"`
	Binding           *DependencyStopOutcomeBinding    `json:"binding,omitempty"`
	SettlementPolicy  string                           `json:"settlement_policy,omitempty"`
	SettlementState   string                           `json:"settlement_state,omitempty"`
	VerifiedAt        *time.Time                       `json:"verified_at,omitempty"`
	Settlement        *DependencyStopOutcomeSettlement `json:"settlement,omitempty"`
}

type CommandProvenanceJob struct {
	ProtectedWorkflow  *ProtectedWorkflowEvidence `json:"protected_workflow,omitempty"`
	ExecutionOutcome   *ExecutionOutcome          `json:"execution_outcome,omitempty"`
	DBID               uint                       `json:"db_id"`
	JobID              string                     `json:"job_id"`
	Project            string                     `json:"project"`
	ProjectCheckID     string                     `json:"project_check_id"`
	Status             scheduler.DiggerJobStatus  `json:"status"`
	WorkflowURL        string                     `json:"workflow_url"`
	WorkflowRunID      int64                      `json:"workflow_run_id"`
	WorkflowRunAttempt int64                      `json:"workflow_run_attempt"`
}

func (db *Database) GetCommandProvenance(orgID uint, repoFullName string, prNumber int, sourceCommentID int64) (*CommandProvenance, error) {
	jobs, _, _, err := db.readCommandEvidence(orgID, repoFullName, prNumber, sourceCommentID, nil, CommandEvidenceOptions{})
	return jobs, err
}

// GetCommandEvidence reads the requested projections from one snapshot.
func (db *Database) GetCommandEvidence(orgID uint, repo *Repo, prNumber int, sourceCommentID int64, rejectionVersion int) (*CommandProvenance, *CommandRejection, error) {
	jobs, rejection, _, err := db.GetPlanSourceEvidence(orgID, repo, prNumber, sourceCommentID, rejectionVersion, false)
	return jobs, rejection, err
}

// GetPlanSourceEvidence reads all requested command evidence in the same snapshot.
func (db *Database) GetPlanSourceEvidence(orgID uint, repo *Repo, prNumber int, sourceCommentID int64, rejectionVersion int, includeRetirement bool) (*CommandProvenance, *CommandRejection, *MergedPlanRetirement, error) {
	return db.GetCommandEvidenceWithOptions(orgID, repo, prNumber, sourceCommentID, CommandEvidenceOptions{
		RejectionVersion: rejectionVersion, IncludeRetirement: includeRetirement,
	})
}

type CommandEvidenceOptions struct {
	RejectionVersion         int
	IncludeRetirement        bool
	IncludeProtectedWorkflow bool
}

// GetCommandEvidenceWithOptions reads each opted-in projection in the same snapshot.
func (db *Database) GetCommandEvidenceWithOptions(orgID uint, repo *Repo, prNumber int, sourceCommentID int64, options CommandEvidenceOptions) (*CommandProvenance, *CommandRejection, *MergedPlanRetirement, error) {
	if repo == nil || orgID != repo.OrganisationID || repo.ID == 0 {
		return nil, nil, nil, errors.New("invalid command evidence scope")
	}
	return db.readCommandEvidence(orgID, repo.RepoFullName, prNumber, sourceCommentID, repo, options)
}

func (db *Database) readCommandEvidence(orgID uint, repoFullName string, prNumber int, sourceCommentID int64, scope *Repo, options CommandEvidenceOptions) (*CommandProvenance, *CommandRejection, *MergedPlanRetirement, error) {
	if orgID == 0 || repoFullName == "" || prNumber <= 0 || sourceCommentID <= 0 {
		return nil, nil, nil, errors.New("command provenance requires organisation, repository, PR and source comment")
	}
	response := &CommandProvenance{Version: 1, Complete: true, Batches: make([]CommandProvenanceBatch, 0)}
	var receipt *CommandRejection
	var retirement *MergedPlanRetirement
	err := db.GormDB.Transaction(func(tx *gorm.DB) error {
		var origins []BatchCommandOrigin
		// Scope the immutable installation snapshot, not mutable batch/report IDs.
		// EXISTS avoids duplicating origins if legacy links contain duplicates.
		err := tx.Where("repo_full_name = ? AND pr_number = ? AND source_comment_id = ?", repoFullName, prNumber, sourceCommentID).
			Where(`EXISTS (SELECT 1 FROM github_app_installation_links l
				JOIN organisations o ON o.id = l.organisation_id
				WHERE l.github_installation_id = batch_command_origins.github_installation_id
				AND o.id = ? AND l.status = ? AND l.deleted_at IS NULL AND o.deleted_at IS NULL)`, orgID, GithubAppInstallationLinkActive).
			Order("batch_id ASC").Limit(MaxCommandProvenanceBatches + 1).Find(&origins).Error
		if err != nil {
			return err
		}
		if len(origins) > MaxCommandProvenanceBatches {
			return ErrProvenanceTooLarge
		}
		var protected bool
		if len(origins) > 0 && options.IncludeProtectedWorkflow {
			protected, err = hasProtectedWorkflowRepository(tx, scope)
			if err != nil {
				return err
			}
		}
		for _, origin := range origins {
			batch, err := commandProvenanceBatch(tx, origin, protected)
			if err != nil {
				return err
			}
			response.Batches = append(response.Batches, batch)
		}
		if scope != nil && len(response.Batches) == 0 {
			reader := &Database{GormDB: tx}
			if options.RejectionVersion != 0 {
				receipt, err = reader.getCommandRejection(orgID, scope, prNumber, sourceCommentID, options.RejectionVersion)
				if err != nil {
					return err
				}
			}
			if options.IncludeRetirement {
				retirement, err = reader.mergedPlanRetirement(orgID, scope.ID, scope.RepoFullName, prNumber, sourceCommentID)
			}
			return err
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, nil, nil, err
	}
	slog.Debug("digger.command_provenance.queried", "org_id", orgID, "repo", repoFullName, "pr_number", prNumber, "source_comment_id", sourceCommentID, "batch_count", len(response.Batches))
	return response, receipt, retirement, nil
}

func commandProvenanceBatch(tx *gorm.DB, origin BatchCommandOrigin, protected bool) (CommandProvenanceBatch, error) {
	result := CommandProvenanceBatch{
		BatchID: origin.BatchID.String(), AggregateCheckID: origin.AggregateCheckID,
		Origin: CommandProvenanceOrigin{
			RepositoryID: origin.RepositoryID, RepoFullName: origin.RepoFullName,
			PrNumber: origin.PrNumber, SourceCommentID: origin.SourceCommentID,
			BodySHA256: origin.BodySHA256, CommitSHA: origin.CommitSHA, Command: origin.Command,
		},
		Jobs: make([]CommandProvenanceJob, 0),
	}
	if len(origin.JobManifest) > MaxCommandProvenanceJobs || len(origin.ExpectedProjects) > MaxCommandProvenanceJobs {
		return result, ErrProvenanceTooLarge
	}
	var batch DiggerBatch
	err := tx.First(&batch, "id = ?", origin.BatchID).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return result, err
	}
	batchMatches := err == nil && commandOriginMatchesBatch(origin, batch)
	if batchMatches {
		result.Status = batch.Status
	}
	jobs, err := commandOriginJobsForEvidence(tx, origin.BatchID, protected)
	if err != nil {
		return result, err
	}
	effectiveHistoricalStatus(&batch, jobs)
	if batchMatches {
		result.Status = batch.Status
	}
	currentManifest, manifestErr := commandOriginManifest(origin, jobs)
	result.ManifestComplete = origin.Sealed && batchMatches && manifestErr == nil && slices.Equal(currentManifest, origin.JobManifest)
	if !result.ManifestComplete {
		slog.Warn("digger.command_provenance.manifest_incomplete", "batch_id", origin.BatchID, "sealed", origin.Sealed, "batch_matches", batchMatches, "current_job_count", len(jobs), "manifest_job_count", len(origin.JobManifest))
	}
	// Return every immutable manifest entry. A missing or changed identity has
	// unknown status/attempt, never another job's successful result. Extra jobs
	// invalidate completeness above; they cannot silently disappear as evidence.
	byID := make(map[uint]DiggerJob, len(jobs))
	for _, job := range jobs {
		byID[job.ID] = job
	}
	for _, entry := range origin.JobManifest {
		out := CommandProvenanceJob{DBID: entry.DBID, JobID: entry.JobID, Project: entry.Project, ProjectCheckID: entry.ProjectCheckID}
		job, exists := byID[entry.DBID]
		if exists && batchMatches && commandProvenanceJobMatches(origin, entry, job) {
			out.Status = job.Status
			out.WorkflowURL = commandOriginString(job.WorkflowRunUrl)
			// Legacy zero values are explicitly unknown, even when a URL exists.
			out.WorkflowRunID = job.WorkflowRunID
			out.WorkflowRunAttempt = job.WorkflowRunAttempt
			if protected && result.ManifestComplete {
				out.ProtectedWorkflow = protectedWorkflowEvidence(origin, entry, job)
			}
			if result.ManifestComplete && job.DependencyRetirementOperationID != nil && job.DependencyStop != nil {
				stop := job.DependencyStop
				var links int64
				if err := tx.Unscoped().Model(&GithubDiggerJobLink{}).Where("digger_job_id = ? AND (github_job_id <> 0 OR github_workflow_run_id <> 0)", job.DiggerJobID).Count(&links).Error; err != nil {
					return result, err
				}
				if links == 0 && batch.CommentId != nil && stop.Snapshot.ReportCommentID == *batch.CommentId && dependencyStopMatchesJob(*stop, job) && stop.Snapshot.AggregateCheckID == result.AggregateCheckID && stop.Snapshot.Origin == result.Origin && slices.Equal(stop.Snapshot.Manifest, origin.JobManifest) {
					out.ExecutionOutcome = dependencyStopOutcome(*stop, job)
				}
			}
			if result.ManifestComplete && job.DependencyRetirementOperationID == nil && job.DispatchProtocolVersion == 1 && job.DependencyRetiredAt != nil && job.DependencyFailureJobID != "" && !jobHasExecutionEvidence(job) && job.Status == scheduler.DiggerJobFailed {
				linked, err := jobHasWorkflowLink(tx, job.DiggerJobID)
				if err != nil {
					return result, err
				}
				if !linked {
					out.ExecutionOutcome = &ExecutionOutcome{Version: 1, Kind: "never_dispatched", Reason: "failed_dependency", PrerequisiteJobID: job.DependencyFailureJobID, RetiredAt: *job.DependencyRetiredAt, DispatchFenced: true}
				} else {
					slog.Error("digger.command_provenance.retirement_conflict", "batch_id", origin.BatchID, "job_id", job.DiggerJobID, "reason", "workflow_attribution_present")
				}
			}
		}
		result.Jobs = append(result.Jobs, out)
	}
	return result, nil
}

func commandProvenanceJobMatches(origin BatchCommandOrigin, entry BatchCommandOriginJob, job DiggerJob) bool {
	// Reuse the same checks as sealing while keeping each independently matching
	// entry readable when a different sibling is missing or has changed.
	partial := origin
	partial.ExpectedProjects = []string{entry.Project}
	manifest, err := commandOriginManifest(partial, []DiggerJob{job})
	return err == nil && len(manifest) == 1 && manifest[0] == entry
}
