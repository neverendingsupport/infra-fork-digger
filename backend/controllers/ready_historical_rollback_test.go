package controllers

import (
	"testing"

	"github.com/diggerhq/digger/backend/models"
	"github.com/stretchr/testify/require"
)

// This fixture also runs on the previous release, without the receipt schema.
func TestHistoricalReadyStaleHeadPreservesIndependentWorkOnRollback(t *testing.T) {
	h := newPullRequestHeadHarness(t)
	h.headAfter = "674e888adef90fdd5a8049efabe369bbdd5e8084"
	lock, err := models.DB.CreateDiggerLock("owner/repo#dev", 2, h.orgID)
	require.NoError(t, err)

	h.send("ready_for_review", "6cd2de444496e57ba52b2b7074cb511e20e85a19", false)

	require.Empty(t, h.ci.runs)
	require.Empty(t, h.checkShas)
	var batches int64
	require.NoError(t, models.DB.GormDB.Model(&models.DiggerBatch{}).Count(&batches).Error)
	require.Zero(t, batches)
	var locks []models.DiggerLock
	require.NoError(t, models.DB.GormDB.Find(&locks).Error)
	require.Len(t, locks, 1)
	require.Equal(t, lock.ID, locks[0].ID)
}
