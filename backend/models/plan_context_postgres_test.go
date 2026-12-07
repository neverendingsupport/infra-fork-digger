package models

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/diggerhq/digger/libs/locking"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func createPlanContextRepo(t *testing.T, db *Database, name string, installationID int64) (Organisation, Repo, PlanContextBinding) {
	t.Helper()
	org := Organisation{Name: name, ExternalId: name, ExternalSource: "test"}
	require.NoError(t, db.GormDB.Create(&org).Error)
	repo := Repo{
		Name: name, RepoFullName: "owner/" + name, OrganisationID: org.ID,
		GithubAppId: 23, GithubAppInstallationId: installationID, DiggerConfig: "pr_locks: false\n",
	}
	require.NoError(t, db.GormDB.Create(&repo).Error)
	_, err := db.CreateGithubInstallationLink(&org, installationID)
	require.NoError(t, err)
	_, err = db.CreateGithubAppInstallation(installationID, repo.GithubAppId, "owner", 1, repo.RepoFullName)
	require.NoError(t, err)
	binding, err := db.PlanContextBinding(t.Context(), org.ExternalId, org.ExternalSource, repo.ID)
	require.NoError(t, err)
	require.Equal(t, PlanContextBinding{repo.ID, org.ID, repo.RepoFullName, repo.GithubAppId, installationID}, binding)
	return org, repo, binding
}

func TestPlanContextStoredLocksPostgres(t *testing.T) {
	db := commandOriginPostgresDB(t, true)
	org, repo, binding := createPlanContextRepo(t, db, "Infra.Test", 67)
	otherOrg, _, otherBinding := createPlanContextRepo(t, db, "other", 68)
	resource := func(project string) string { return locking.ProjectLockResource(repo.RepoFullName, project) }
	create := func(project string, pr int, orgID uint) *DiggerLock {
		lock, err := db.CreateDiggerLock(resource(project), pr, orgID)
		require.NoError(t, err)
		return lock
	}
	var indexValid bool
	require.NoError(t, db.GormDB.Raw(`SELECT indisvalid FROM pg_index
        WHERE indexrelid = 'idx_digger_active_lock_resource'::regclass`).Scan(&indexValid).Error)
	require.True(t, indexValid)

	closedOwner := create("old-config", 99, org.ID)
	retainedOwner := create("project-001", 123, org.ID)
	softDeleted := create("deleted", 22, org.ID)
	require.NoError(t, db.GormDB.Delete(softDeleted).Error)
	create("foreign", 67890, otherOrg.ID)
	create("invalid", 0, org.ID)
	require.NoError(t, db.GormDB.Exec(`INSERT INTO digger_locks(resource, lock_id, organisation_id)
        VALUES (?, NULL, ?), (?, 8, NULL)`, resource("null-pr"), org.ID, resource("null-org")).Error)
	// The collision may contain identical owners, any number of live rows,
	// or a mixture of foreign and local rows.
	require.NoError(t, db.GormDB.Exec(`INSERT INTO digger_locks (resource, lock_id, organisation_id)
        SELECT ?, 77, ? FROM generate_series(1, 1500)`, resource("duplicate"), org.ID).Error)
	create("mixed", 11, org.ID)
	create("mixed", 12, otherOrg.ID)
	_, err := db.CreateDiggerLock(locking.ProjectLockResource(otherBinding.FullName, "independent"), 31, otherOrg.ID)
	require.NoError(t, err)
	create("percent_%-not-the-key", 63, org.ID)
	create("Case", 64, org.ID)

	projects := []string{"old-config", "duplicate", "foreign", "null-pr", "null-org", "invalid", "mixed", "deleted", "percent_%", "case", "independent", "project-001"}
	for i := MaxPlanContextLockResources - len(projects) + 1; i >= 2; i-- {
		projects = append(projects, fmt.Sprintf("project-%03d", i))
	}
	require.Len(t, projects, MaxPlanContextLockResources)
	var storedBefore []DiggerLock
	require.NoError(t, db.GormDB.Unscoped().Order("id").Find(&storedBefore).Error)
	locks, err := db.PlanContextLocks(t.Context(), org.ExternalId, org.ExternalSource, binding, projects)
	require.NoError(t, err)
	require.Len(t, locks, MaxPlanContextLockResources)
	require.Equal(t, "old-config", projects[0], "the caller's slice is unchanged")
	expected := map[string]PlanContextLock{
		"duplicate":   {State: "ambiguous", Reason: "duplicate_live_rows"},
		"mixed":       {State: "ambiguous", Reason: "duplicate_live_rows"},
		"foreign":     {State: "unknown", Reason: "foreign_organisation"},
		"invalid":     {State: "unknown", Reason: "invalid_owner"},
		"null-org":    {State: "unknown", Reason: "invalid_owner"},
		"null-pr":     {State: "unknown", Reason: "invalid_owner"},
		"old-config":  {State: "held", Owners: []PlanContextLockOwner{{RowID: closedOwner.ID, PRNumber: 99}}},
		"project-001": {State: "held", Owners: []PlanContextLockOwner{{RowID: retainedOwner.ID, PRNumber: 123}}},
	}
	for i, got := range locks {
		if i > 0 {
			require.Less(t, locks[i-1].Project, got.Project)
		}
		want, exists := expected[got.Project]
		if !exists {
			want.State = "unlocked"
		}
		if want.Owners == nil {
			want.Owners = []PlanContextLockOwner{}
		}
		want.Project = got.Project
		want.Resource = resource(got.Project)
		require.Equal(t, want, got)
	}
	var storedAfter []DiggerLock
	require.NoError(t, db.GormDB.Unscoped().Order("id").Find(&storedAfter).Error)
	require.Equal(t, storedBefore, storedAfter, "observing stored owners cannot change timestamps or release old rows")
	require.NoError(t, db.GormDB.Delete(closedOwner).Error)
	locks, err = db.PlanContextLocks(t.Context(), org.ExternalId, org.ExternalSource, binding, []string{"old-config", "old-config"})
	require.NoError(t, err)
	require.Equal(t, []PlanContextLock{{Project: "old-config", Resource: resource("old-config"), State: "unlocked", Owners: []PlanContextLockOwner{}}}, locks)
}

func TestPlanContextBindingChangesPostgres(t *testing.T) {
	db := commandOriginPostgresDB(t, true)
	org, repo, expected := createPlanContextRepo(t, db, "repo", 67)
	for _, scope := range [][2]string{{org.ExternalId, "wrong"}, {"wrong", org.ExternalSource}, {"", org.ExternalSource}} {
		_, err := db.PlanContextBinding(t.Context(), scope[0], scope[1], repo.ID)
		require.ErrorIs(t, err, ErrPlanContextBinding)
	}
	locks, err := db.PlanContextLocks(t.Context(), org.ExternalId, org.ExternalSource, expected, nil)
	require.NoError(t, err)
	require.Equal(t, []PlanContextLock{}, locks)

	type change struct {
		table  string
		filter string
		column string
		value  any
		before any
	}
	repoWhere := fmt.Sprintf("id = %d", repo.ID)
	orgWhere := fmt.Sprintf("id = %d", org.ID)
	installWhere := fmt.Sprintf("github_installation_id = %d", repo.GithubAppInstallationId)
	for _, c := range []change{
		{"repos", repoWhere, "deleted_at", time.Now(), nil},
		{"organisations", orgWhere, "deleted_at", time.Now(), nil},
		{"repos", repoWhere, "vcs", "gitlab", "github"},
		{"github_app_installations", installWhere, "deleted_at", time.Now(), nil},
		{"github_app_installations", installWhere, "status", GithubAppInstallDeleted, GithubAppInstallActive},
		{"github_app_installations", installWhere, "github_app_id", int64(45), repo.GithubAppId},
		{"github_app_installation_links", installWhere, "deleted_at", time.Now(), nil},
		{"github_app_installation_links", installWhere, "status", GithubAppInstallationLinkInactive, GithubAppInstallationLinkActive},
	} {
		t.Run(c.table+"/"+c.column, func(t *testing.T) {
			row := db.GormDB.Table(c.table).Where(c.filter)
			require.NoError(t, row.Update(c.column, c.value).Error)
			_, err = db.PlanContextBinding(t.Context(), org.ExternalId, org.ExternalSource, repo.ID)
			require.ErrorIs(t, err, ErrPlanContextBinding)
			locks, err = db.PlanContextLocks(t.Context(), org.ExternalId, org.ExternalSource, expected, nil)
			require.ErrorIs(t, err, ErrPlanContextBinding, "empty scope must still revalidate the binding")
			require.Nil(t, locks)
			require.NoError(t, row.Update(c.column, c.before).Error)
			reopened, err := db.PlanContextBinding(t.Context(), org.ExternalId, org.ExternalSource, repo.ID)
			require.NoError(t, err)
			require.Equal(t, expected, reopened)
		})
	}
	otherOrg, _, _ := createPlanContextRepo(t, db, "other", 69)
	conflict := GithubAppInstallationLink{OrganisationId: otherOrg.ID, GithubInstallationId: repo.GithubAppInstallationId, Status: GithubAppInstallationLinkActive}
	require.NoError(t, db.GormDB.Create(&conflict).Error)
	_, err = db.PlanContextBinding(t.Context(), org.ExternalId, org.ExternalSource, repo.ID)
	require.ErrorIs(t, err, ErrPlanContextBinding)
	require.NoError(t, db.GormDB.Delete(&conflict).Error)

	const renamed = "owner/renamed"
	const newInstallation = int64(79)
	_, err = db.CreateGithubAppInstallation(newInstallation, repo.GithubAppId, "owner", 1, renamed)
	require.NoError(t, err)
	_, err = db.CreateGithubInstallationLink(&org, newInstallation)
	require.NoError(t, err)
	require.NoError(t, db.GormDB.Model(&repo).Updates(map[string]any{
		"repo_full_name": renamed, "github_app_installation_id": newInstallation,
	}).Error)
	rebound, err := db.PlanContextBinding(t.Context(), org.ExternalId, org.ExternalSource, repo.ID)
	require.NoError(t, err)
	require.Equal(t, renamed, rebound.FullName)
	require.Equal(t, newInstallation, rebound.InstallationID)
	locks, err = db.PlanContextLocks(t.Context(), org.ExternalId, org.ExternalSource, expected, []string{"dev"})
	require.ErrorIs(t, err, ErrPlanContextBinding)
	require.Nil(t, locks)
}

func TestPlanContextLockSnapshotPostgres(t *testing.T) {
	db := commandOriginPostgresDB(t, true)
	org, repo, binding := createPlanContextRepo(t, db, "first", 67)
	otherOrg, _, otherBinding := createPlanContextRepo(t, db, "second", 68)
	first, err := db.CreateDiggerLock(locking.ProjectLockResource(binding.FullName, "dev"), 41, org.ID)
	require.NoError(t, err)
	actor, _ := commandOriginPostgresActor(t, db)
	atLockQuery, resume := make(chan struct{}), make(chan struct{})
	resumed := false
	defer func() {
		if !resumed {
			close(resume)
		}
	}()
	require.NoError(t, actor.GormDB.Callback().Row().Before("gorm:row").Register("plan_context_snapshot", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "json_array_elements_text") {
			close(atLockQuery)
			<-resume
		}
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		locks []PlanContextLock
		err   error
	}
	done := make(chan result, 1)
	go func() {
		locks, err := actor.PlanContextLocks(ctx, org.ExternalId, org.ExternalSource, binding, []string{"dev"})
		done <- result{locks, err}
	}()
	select {
	case <-atLockQuery:
	case <-ctx.Done():
		t.Fatal("binding read never reached the exact lock query")
	}

	// Commit a lock change and a binding invalidation while the first read is
	// between its two queries. Neither writer nor a second repository waits.
	require.NoError(t, db.GormDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(first).Update("lock_id", 45).Error; err != nil {
			return err
		}
		return tx.Delete(&repo).Error
	}))
	second, err := db.CreateDiggerLock(locking.ProjectLockResource(otherBinding.FullName, "dev"), 52, otherOrg.ID)
	require.NoError(t, err)
	otherLocks, err := db.PlanContextLocks(ctx, otherOrg.ExternalId, otherOrg.ExternalSource, otherBinding, []string{"dev"})
	require.NoError(t, err)
	require.Equal(t, []PlanContextLockOwner{{RowID: second.ID, PRNumber: 52}}, otherLocks[0].Owners)
	close(resume)
	resumed = true
	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.Equal(t, []PlanContextLockOwner{{RowID: first.ID, PRNumber: 41}}, got.locks[0].Owners)
	case <-ctx.Done():
		t.Fatal("first repository observation did not finish")
	}
	_, err = db.PlanContextLocks(ctx, org.ExternalId, org.ExternalSource, binding, []string{"dev"})
	require.ErrorIs(t, err, ErrPlanContextBinding)
}

func TestPlanContextRejectsInvalidLockScope(t *testing.T) {
	db := &Database{}
	binding := PlanContextBinding{RepoID: 1, OrganisationID: 1, FullName: "org/repo", AppID: 2, InstallationID: 3}
	for _, invalid := range []string{"", "  ", "\x00", "\xff", "project\n", "other/repo#project", "project\u0085"} {
		_, err := db.PlanContextLocks(t.Context(), "org", "test", binding, []string{invalid})
		require.ErrorIs(t, err, ErrPlanContextLockScope)
	}
	_, err := db.PlanContextLocks(t.Context(), "org", "test", binding, []string{strings.Repeat("a", MaxPlanContextProjectBytes+1)})
	require.ErrorIs(t, err, ErrPlanContextLockLimit)
	_, err = db.PlanContextLocks(t.Context(), "org", "test", binding, make([]string, MaxPlanContextLockResources+1))
	require.ErrorIs(t, err, ErrPlanContextLockLimit)
	binding.FullName = "org/repo#attacker"
	_, err = db.PlanContextLocks(t.Context(), "org", "test", binding, []string{"dev"})
	require.ErrorIs(t, err, ErrPlanContextBinding)
}
