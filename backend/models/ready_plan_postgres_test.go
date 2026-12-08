package models

import (
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/diggerhq/digger/libs/locking"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestReadyPlanPermanentClaimAndTerminalReceiptPostgres(t *testing.T) {
	db := commandOriginPostgresDB(t, true)
	_, repo, binding := createPlanContextRepo(t, db, "ready-outcome", 12)
	source := ReadyPlanAttempt{
		RepositoryID: 540, ReadyEventID: 55, PRID: 440, PRNumber: 2, SenderID: 4,
		OrganisationID: binding.OrganisationID, RepoID: repo.ID, RepoFullName: repo.RepoFullName,
		AppID: binding.AppID, InstallationID: binding.InstallationID,
		ReadyAt: time.Now().UTC(), HeadSHA: strings.Repeat("a", 40),
		BaseSHA: strings.Repeat("b", 40), BaseRef: "main",
	}
	type answer struct {
		attempt ReadyPlanAttempt
		claimed bool
		err     error
	}
	answers := make(chan answer, 8)
	var ready sync.WaitGroup
	for range cap(answers) {
		ready.Go(func() {
			attempt := source
			attempt.DeliveryID = uuid.New()
			claimed, err := db.ClaimReadyPlanAttempt(t.Context(), &attempt)
			answers <- answer{attempt, claimed, err}
		})
	}
	ready.Wait()
	close(answers)
	var owner ReadyPlanAttempt
	for result := range answers {
		require.NoError(t, result.err)
		if result.claimed {
			require.Equal(t, uuid.Nil, owner.DeliveryID)
			owner = result.attempt
		}
	}
	require.NotEqual(t, uuid.Nil, owner.DeliveryID)
	pending, err := db.ReadReadyPlanAttempt(t.Context(), binding, 2, 55)
	require.NoError(t, err)
	require.Equal(t, ReadyPlanPending, pending.State)
	projects := []string{"beta", "alpha"}
	require.NoError(t, db.SetReadyPlanScope(t.Context(), &owner, owner.HeadSHA, strings.Repeat("d", 64), projects))
	require.Equal(t, []string{"beta", "alpha"}, projects)
	require.Error(t, db.RecordReadyPlanRejection(t.Context(), &owner, "outside-scope", 10))
	require.NoError(t, db.RecordReadyPlanRejection(t.Context(), &owner, "beta", 10))
	require.ErrorIs(t, db.RecordReadyPlanRejection(t.Context(), &owner, "alpha", 11), ErrReadyPlanAttemptChanged)
	rejected, err := db.ReadReadyPlanAttempt(t.Context(), binding, 2, 55)
	require.NoError(t, err)
	require.Equal(t, ReadyPlanLockRejected, rejected.State)
	require.Equal(t, []string{"alpha", "beta"}, rejected.Projects)
	require.Equal(t, 10, *rejected.LockHolderPR)
	require.Equal(t, "beta", *rejected.ConflictingProject)

	newOwner := source
	newOwner.ReadyEventID++
	newOwner.DeliveryID = uuid.New()
	accepted, err := db.ClaimReadyPlanAttempt(t.Context(), &newOwner)
	require.NoError(t, err)
	require.True(t, accepted)
	largeScope := append([]string{}, projects...)
	for i := range MaxPlanContextLockResources {
		largeScope = append(largeScope, "project-"+strconv.Itoa(i))
	}
	require.NoError(t, db.SetReadyPlanScope(t.Context(), &newOwner, newOwner.HeadSHA, strings.Repeat("d", 64), largeScope))
	createBatch := func(head string) (*DiggerBatch, error) {
		return db.CreateDiggerBatch(DiggerVCSGithub, binding.InstallationID, "owner", "repo", repo.RepoFullName, 2,
			"", "branch", scheduler.DiggerCommandPlan, nil, 0, "", false, true, nil, head, nil, nil, &newOwner)
	}
	_, err = createBatch(newOwner.BaseSHA)
	require.ErrorIs(t, err, ErrReadyPlanAttemptChanged)
	var batches int64
	require.NoError(t, db.GormDB.Model(&DiggerBatch{}).Count(&batches).Error)
	require.Zero(t, batches)
	batch, err := createBatch(newOwner.HeadSHA)
	require.NoError(t, err)
	attached, err := db.ReadReadyPlanAttempt(t.Context(), binding, 2, 56)
	require.NoError(t, err)
	require.Equal(t, ReadyPlanPending, attached.State)
	require.Len(t, attached.Projects, len(largeScope))
	require.Equal(t, batch.ID, *attached.BatchID)
	require.ErrorIs(t, db.RecordReadyPlanRejection(t.Context(), &newOwner, "beta", 10), ErrReadyPlanAttemptChanged)
	require.Error(t, db.GormDB.Model(attached).Update("batch_id", uuid.New()).Error)
	require.ErrorIs(t, db.FinishReadyPlanBatch(t.Context(), &newOwner, uuid.New()), ErrReadyPlanAttemptChanged)
	require.NoError(t, db.FinishReadyPlanBatch(t.Context(), &newOwner, batch.ID))
	finished, err := db.ReadReadyPlanAttempt(t.Context(), binding, 2, 56)
	require.NoError(t, err)
	require.Equal(t, ReadyPlanBatchRecorded, finished.State)
	require.Equal(t, batch.ID, *finished.BatchID)
}

func TestReadyHistoricalDrainIsIndependentAndImmutablePostgres(t *testing.T) {
	db := commandOriginPostgresDB(t, true)
	drain := ReadyHistoricalDrain{RepositoryID: 71, AppID: 3, InstallationID: 23, FullName: "owner/repo",
		WriterRevision: strings.Repeat("a", 40), DrainedAt: time.Now().UTC().Add(-time.Second).Truncate(time.Second), SHA256: strings.Repeat("d", 64)}
	drain.ClosedBefore = drain.DrainedAt.Add(-time.Second)
	require.NoError(t, db.InstallReadyHistoricalDrain(t.Context(), drain))
	require.NoError(t, db.InstallReadyHistoricalDrain(t.Context(), drain))
	stored, err := db.ReadReadyHistoricalDrain(t.Context(), drain.FullName, drain.AppID, drain.InstallationID)
	require.NoError(t, err)
	require.Equal(t, drain, *stored)
	other, err := db.ReadReadyHistoricalDrain(t.Context(), drain.FullName, drain.AppID, drain.InstallationID+1)
	require.NoError(t, err)
	require.Nil(t, other)
	changed := drain
	changed.SHA256 = strings.Repeat("e", 64)
	require.Error(t, db.InstallReadyHistoricalDrain(t.Context(), changed))
	changed = drain
	changed.ClosedBefore = drain.DrainedAt
	require.Error(t, db.InstallReadyHistoricalDrain(t.Context(), changed))
	stoppedHandoff := drain
	stoppedHandoff.InstallationID++
	stoppedHandoff.ClosedBefore = stoppedHandoff.DrainedAt
	require.NoError(t, db.InstallReadyHistoricalDrain(t.Context(), stoppedHandoff))
	require.Error(t, db.GormDB.Exec("DELETE FROM public.ready_historical_drains").Error)
	cutover, err := db.ReadyPlanCutover(t.Context())
	require.NoError(t, err)
	require.True(t, cutover.IsZero())
}

func TestHistoricalReadyInventoryKeepsOldAndRebasedWorkPostgres(t *testing.T) {
	db := commandOriginPostgresDB(t, true)
	org, repo, binding := createPlanContextRepo(t, db, "legacy-ready", 15)
	stale, closed := strings.Repeat("a", 40), strings.Repeat("b", 40)
	makeBatch := func(head string, installationID int64) *DiggerBatch {
		batch := DiggerBatch{ID: uuid.New(), DiggerBatchID: uuid.NewString()[:12], VCS: DiggerVCSGithub,
			RepoFullName: repo.RepoFullName, PrNumber: 3384, CommitSha: head, GithubInstallationId: installationID,
			BatchType: scheduler.DiggerCommandPlan, Status: scheduler.BatchJobStarted}
		require.NoError(t, db.GormDB.Create(&batch).Error)
		return &batch
	}
	unassigned := makeBatch("", binding.InstallationID)
	require.NoError(t, db.GormDB.Delete(unassigned).Error)
	makeBatch(stale, binding.InstallationID)
	rebased := makeBatch(closed, binding.InstallationID)
	makeBatch(stale, 99)
	batchID := rebased.ID.String()
	summary := DiggerJobSummary{}
	require.NoError(t, db.GormDB.Create(&summary).Error)
	checkID := "12345"
	job := DiggerJob{DiggerJobID: "rebased-project-job", BatchID: &batchID, CheckRunId: &checkID,
		ProjectName: "github-access", DiggerJobSummaryID: summary.ID,
		Status: scheduler.DiggerJobCreated, WorkflowRunID: 789, WorkflowRunAttempt: 2}
	require.NoError(t, db.GormDB.Create(&job).Error)
	claimed, err := db.ClaimDiggerJobDispatch(&job)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, db.GormDB.Delete(&job).Error)
	resource := locking.ProjectLockResource(repo.RepoFullName, "github-access")
	held, err := db.CreateDiggerLock(resource, 3384, org.ID)
	require.NoError(t, err)
	_, err = db.CreateDiggerLock(locking.ProjectLockResource(repo.RepoFullName, "unrelated"), 3100, org.ID)
	require.NoError(t, err)

	work, err := db.ReadHistoricalReadyWork(t.Context(), binding, 3384)
	require.NoError(t, err)
	require.True(t, work.WithinInventoryLimits)
	require.True(t, work.OtherInstallationFound)
	require.Len(t, work.Batches, 3, "zero-job, unassigned and rebased batches remain observable")
	require.Contains(t, work.Batches, HistoricalReadyBatch{ID: unassigned.ID.String(), CommitSHA: "", BatchType: scheduler.DiggerCommandPlan, Status: scheduler.BatchJobStarted, Deleted: true})
	require.Len(t, work.Jobs, 1, "a deleted job is retained for accounting")
	require.Equal(t, batchID, work.Jobs[0].BatchID)
	require.True(t, work.Jobs[0].Deleted)
	require.NotNil(t, work.Jobs[0].DispatchStartedAt)
	require.Equal(t, int64(789), work.Jobs[0].WorkflowRunID)
	require.Equal(t, int64(12345), work.Jobs[0].ProjectCheckID)
	require.Equal(t, int64(2), work.Jobs[0].WorkflowRunAttempt)
	require.Equal(t, []HistoricalReadyLock{{ID: held.ID, Resource: resource}}, work.Locks)
	var locked DiggerLock
	require.NoError(t, db.GormDB.First(&locked, held.ID).Error)
	require.Equal(t, 3384, locked.LockId)
}
