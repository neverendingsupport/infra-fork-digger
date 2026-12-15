package models

import (
	"fmt"
	"testing"
	"time"

	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStagePRClosePostgresRetiresWaitingJobs(t *testing.T) {
	t.Setenv("DIGGER_DEPENDENCY_RETIREMENT_QUALIFICATION_ENABLED", "true")
	db := commandOriginPostgresDB(t, true)
	batch := newCommandOriginBatch(t, db, uuid.New())
	jobs := map[scheduler.DiggerJobStatus]DiggerJob{}
	for _, status := range []scheduler.DiggerJobStatus{scheduler.DiggerJobCreated, scheduler.DiggerJobQueuedForRun,
		scheduler.DiggerJobTriggered, scheduler.DiggerJobSucceeded} {
		job, err := db.CreateDiggerJob(batch.ID, []byte(`{}`), "digger_workflow.yml", nil, nil, "lazy", fmt.Sprintf("project-%d", status))
		require.NoError(t, err)
		require.NoError(t, db.GormDB.Model(&DiggerJob{}).Where("id = ?", job.ID).Update("status", status).Error)
		jobs[status] = dependencySavedJob(t, db, job.ID)
	}
	closed := time.Now().UTC().Add(time.Minute)
	// A batch created after the close, as an apply after merge would be.
	later := newCommandOriginBatch(t, db, uuid.New())
	require.NoError(t, db.GormDB.Model(&DiggerBatch{}).Where("id = ?", later.ID).Update("created_at", closed.Add(time.Second)).Error)
	afterClose, err := db.CreateDiggerJob(later.ID, []byte(`{}`), "digger_workflow.yml", nil, nil, "lazy", "after-close")
	require.NoError(t, err)

	record := PRLockCleanup{Key: "close", InstallationID: batch.GithubInstallationId, Repo: batch.RepoFullName,
		Number: batch.PrNumber, ClosedAt: &closed}
	require.NoError(t, db.StagePRClose(t.Context(), record))
	require.NoError(t, db.StagePRClose(t.Context(), record), "a redelivered close changes nothing")

	for status, job := range jobs {
		saved := dependencySavedJob(t, db, job.ID)
		waiting := status == scheduler.DiggerJobCreated || status == scheduler.DiggerJobQueuedForRun
		require.Equal(t, waiting, saved.DependencyRetiredAt != nil, status)
		if waiting {
			require.Equal(t, scheduler.DiggerJobFailed, saved.Status)
			require.Equal(t, "PR closed before it was dispatched", saved.DependencySkipReason())
			claimed, err := db.ClaimDiggerJobDispatch(&saved)
			require.NoError(t, err)
			require.False(t, claimed, "a retired job can't be dispatched")
		} else {
			require.Equal(t, status, saved.Status)
		}
	}
	require.Nil(t, dependencySavedJob(t, db, afterClose.ID).DependencyRetiredAt)
}
