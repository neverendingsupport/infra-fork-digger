package models

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func mergedPlanFixture(t *testing.T) (*Database, PlanContextBinding, MergedPlanRetirement) {
	t.Helper()
	db := commandOriginPostgresDB(t, true)
	org := setCommandOriginScope(t, db, 77)
	repo := Repo{Name: "repo", RepoFullName: "owner/repo", OrganisationID: org, GithubAppId: 23, GithubAppInstallationId: 77}
	require.NoError(t, db.GormDB.Create(&repo).Error)
	_, err := db.CreateGithubAppInstallation(77, 23, "owner", 1, repo.RepoFullName)
	require.NoError(t, err)
	binding, err := db.PlanContextBinding(t.Context(), "77", "test", repo.ID)
	require.NoError(t, err)
	source := commandSource()
	return db, binding, MergedPlanRetirement{
		MergedPlanSource: MergedPlanSource{
			RepositoryID: source.RepositoryID, AppID: 23, InstallationID: 77,
			BodySHA256: source.BodySHA256, SourceCreatedAt: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		RepoFullName: repo.RepoFullName, PRNumber: 41, SourceCommentID: source.CommentID,
		MergedHeadSHA: strings.Repeat("a", 40), MergeCommitSHA: strings.Repeat("b", 40),
	}
}

func TestMergedPlanRetirementPreservesExistingWork(t *testing.T) {
	db, b, r := mergedPlanFixture(t)
	retire := func() (*MergedPlanRetirement, error) {
		return db.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator")
	}
	hold := func(reason string) {
		t.Helper()
		receipt, err := retire()
		require.Nil(t, receipt)
		var conflict *MergedPlanConflict
		require.ErrorAs(t, err, &conflict)
		require.Equal(t, reason, conflict.Reason)
	}
	r.SourceCreatedAt = time.Now().Add(time.Hour)
	hold("outside_plan_capture_epoch")
	r.SourceCreatedAt = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	lock, err := db.CreateDiggerLock(b.FullName+"#test", r.PRNumber, b.OrganisationID)
	require.NoError(t, err)
	lockedReceipt, err := retire()
	require.NoError(t, err)
	require.Equal(t, "prior_work_requires_review", lockedReceipt.SettlementState)
	require.True(t, lockedReceipt.PriorWork.ProjectLockHeld)
	r.SourceCommentID++
	require.NoError(t, db.GormDB.Delete(lock).Error)
	batch := newCommandOriginBatch(t, db, uuid.New())
	job := commandOriginPostgresJob(t, db, batch, "legacy")
	for _, tc := range []struct {
		name    string
		status  scheduler.DiggerJobStatus
		claimed bool
	}{
		{"queued", scheduler.DiggerJobQueuedForRun, false},
		{"claimed", scheduler.DiggerJobCreated, true},
		{"in flight", scheduler.DiggerJobStarted, true},
		{"legacy terminal", scheduler.DiggerJobSucceeded, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var claim *time.Time
			if tc.claimed {
				n := time.Now().UTC().Truncate(time.Microsecond)
				claim = &n
			}
			require.NoError(t, db.GormDB.Exec("UPDATE digger_jobs SET status=?,workflow_dispatch_started_at=? WHERE id=?", tc.status, claim, job.ID).Error)
			r.SourceCommentID++
			blocked, err := retire()
			require.NoError(t, err)
			require.Equal(t, []string{batch.ID.String()}, blocked.PriorWork.BatchIDs)
			require.True(t, blocked.RedeliveryFenced)
			require.Equal(t, "prior_work_requires_review", blocked.SettlementState)
			var after DiggerJob
			require.NoError(t, db.GormDB.First(&after, job.ID).Error)
			require.Equal(t, tc.status, after.Status)
			if claim == nil {
				require.Nil(t, after.WorkflowDispatchStartedAt)
				claimed, err := db.ClaimDiggerJobDispatch(&after)
				require.NoError(t, err)
				require.True(t, claimed, "already queued work keeps its independent dispatch permission")
			} else {
				require.True(t, after.WorkflowDispatchStartedAt.Equal(*claim))
			}
		})
	}
	// A source-scoped read still finds no command attribution for that job.
	repo := &Repo{Model: gorm.Model{ID: b.RepoID}, OrganisationID: b.OrganisationID, RepoFullName: b.FullName}
	manifest, _, receipt, err := db.GetPlanSourceEvidence(b.OrganisationID, repo, r.PRNumber, r.SourceCommentID, 2, true)
	require.NoError(t, err)
	require.Empty(t, manifest.Batches)
	require.Equal(t, "prior_work_requires_review", receipt.SettlementState)

	// A different PR's unqualified job and current lock must survive settlement.
	r.PRNumber++
	r.SourceCommentID++
	foreignLock, err := db.CreateDiggerLock(b.FullName+"#test", batch.PrNumber, b.OrganisationID)
	require.NoError(t, err)
	result, err := retire()
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, "unknown", result.PriorExecution)
	require.Equal(t, "clear", result.SettlementState)
	require.NoError(t, db.GormDB.First(&DiggerLock{}, foreignLock.ID).Error)
	require.NoError(t, db.GormDB.First(&DiggerJob{}, job.ID).Error)

	// A known admission without a batch also represents possibly accepted work.
	r.SourceCommentID++
	src := GitHubCommandSource{RepositoryID: r.RepositoryID, CommentID: r.SourceCommentID, BodySHA256: r.BodySHA256}
	ok, err := db.AdmitCommentCommand(src)
	require.NoError(t, err)
	require.True(t, ok)
	hold("source_already_decided")
}

func TestMergedPlanRetirementConcurrentAdmission(t *testing.T) {
	db, b, r := mergedPlanFixture(t)
	first, pid1 := commandOriginPostgresActor(t, db)
	second, pid2 := commandOriginPostgresActor(t, db)
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprint("admission_commits_", commit), func(t *testing.T) {
			r.SourceCommentID++
			src := GitHubCommandSource{RepositoryID: r.RepositoryID, CommentID: r.SourceCommentID, BodySHA256: r.BodySHA256}
			tx := first.GormDB.Begin()
			defer tx.Rollback()
			require.NoError(t, tx.Error)
			allowed, err := (&Database{GormDB: tx}).AdmitCommentCommand(src)
			require.NoError(t, err)
			require.True(t, allowed)
			done := make(chan error, 1)
			go func() { _, e := second.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator"); done <- e }()
			commandOriginPostgresWaitForBlocker(t, db, pid2, pid1)
			if commit {
				require.NoError(t, tx.Commit().Error)
			} else {
				require.NoError(t, tx.Rollback().Error)
			}
			err = commandOriginPostgresResult(t, done)
			if commit {
				require.ErrorContains(t, err, "source_already_decided")
			} else {
				require.NoError(t, err)
			}
			allowed, err = first.AdmitCommentCommand(src)
			require.NoError(t, err)
			require.Equal(t, commit, allowed)
		})
	}
}

func TestMergedPlanRetirementIndependentOrigin(t *testing.T) {
	db, b, r := mergedPlanFixture(t)
	batch := newCommandOriginBatch(t, db, uuid.New())
	independent := commandSource()
	independent.CommentID++
	require.NoError(t, db.CreateBatchCommandOrigin(batch.ID, independent, []string{"dev"}))
	job := commandOriginPostgresJob(t, db, batch, "dev")
	require.NoError(t, db.GormDB.Exec("UPDATE digger_jobs SET status=?,workflow_dispatch_started_at=clock_timestamp() WHERE id=?", scheduler.DiggerJobStarted, job.ID).Error)
	result, err := db.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator")
	require.NoError(t, err)
	require.True(t, result.RedeliveryFenced)
	again, err := db.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator")
	require.NoError(t, err)
	require.Equal(t, result, again)
	r.SourceCommentID = independent.CommentID
	_, err = db.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator")
	require.ErrorContains(t, err, "source_already_decided")
	var current DiggerJob
	require.NoError(t, db.GormDB.First(&current, job.ID).Error)
	require.Equal(t, scheduler.DiggerJobStarted, current.Status)
	require.NotNil(t, current.WorkflowDispatchStartedAt)
}

func TestMergedPlanRetirementIncompleteInventorySurvivesPurge(t *testing.T) {
	db, b, r := mergedPlanFixture(t)
	var firstBatch DiggerBatch
	for i := 0; i < 21; i++ {
		batch := newCommandOriginBatch(t, db, uuid.New())
		if i == 0 {
			firstBatch = batch
		}
	}
	require.NoError(t, db.GormDB.Delete(&firstBatch).Error)
	result, err := db.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator")
	require.NoError(t, err)
	require.False(t, result.PriorWork.InventoryComplete)
	require.Len(t, result.PriorWork.BatchIDs, 20)
	require.Equal(t, "prior_work_requires_review", result.SettlementState)
	require.NoError(t, db.GormDB.Exec("DELETE FROM digger_batches WHERE repo_full_name=?", b.FullName).Error)
	after, err := db.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator")
	require.NoError(t, err)
	require.Equal(t, result, after)
	foreign := newCommandOriginBatch(t, db, uuid.New())
	require.NoError(t, db.GormDB.Model(&foreign).Update("github_installation_id", 81).Error)
	r.SourceCommentID++
	undisclosed, err := db.RetireMergedPlan(t.Context(), "77", "test", b, r, "operator")
	require.NoError(t, err)
	require.False(t, undisclosed.PriorWork.InventoryComplete)
	require.Empty(t, undisclosed.PriorWork.BatchIDs)
	require.Equal(t, "prior_work_requires_review", undisclosed.SettlementState)
}
