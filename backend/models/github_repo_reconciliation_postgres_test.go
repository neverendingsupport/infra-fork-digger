package models

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGithubRepositoryReconciliationPostgres(t *testing.T) {
	db := commandOriginPostgresDB(t, true)
	org := &Organisation{Name: "sandbox", ExternalId: "sandbox", ExternalSource: "digger"}
	require.NoError(t, db.GormDB.Create(org).Error)
	const installation = 171074811
	const app = 27
	const target = "neverendingsupport/infra-digger-sandbox"
	_, err := db.CreateGithubInstallationLink(org, installation)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(installation, app, "neverendingsupport", 123, target)
	require.NoError(t, err)
	repo := Repo{Name: "neverendingsupport-infra-digger-sandbox", RepoFullName: target, OrganisationID: org.ID,
		VCS: DiggerVCSGithub, GithubAppId: app, GithubAppInstallationId: installation, DefaultBranch: "main",
	}
	id, err := db.RestoreGithubRepositoryOwnership(context.Background(), repo)
	require.NoError(t, err)
	require.NotZero(t, id)
	require.NoError(t, db.GormDB.Delete(&Repo{}, id).Error)
	restoredID, err := db.RestoreGithubRepositoryOwnership(context.Background(), repo)
	require.NoError(t, err)
	require.Equal(t, id, restoredID)
	_, err = db.GithubRepoRemoved(installation, app, target)
	require.NoError(t, err)
	_, err = db.RestoreGithubRepositoryOwnership(context.Background(), repo)
	require.ErrorIs(t, err, ErrGithubRepositoryBindingConflict)
}
