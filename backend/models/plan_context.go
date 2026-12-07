package models

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/diggerhq/digger/libs/locking"
	"gorm.io/gorm"
)

const (
	MaxPlanContextLockResources = 640
	MaxPlanContextProjectBytes  = 256
)

var (
	ErrPlanContextBinding   = errors.New("plan context repository binding missing or changed")
	ErrPlanContextLockLimit = errors.New("plan context lock scope exceeds the read limit")
	ErrPlanContextLockScope = errors.New("invalid plan context lock scope")
)

var planContextRepoName = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

// PlanContextBinding identifies the active Digger repository and installation.
type PlanContextBinding struct {
	RepoID         uint
	OrganisationID uint
	FullName       string
	AppID          int64
	InstallationID int64
}

type PlanContextLockOwner struct {
	RowID    uint `json:"row_id"`
	PRNumber int  `json:"pr_number"`
}

// PlanContextLock describes the stored observation for one exact resource.
type PlanContextLock struct {
	Project  string                 `json:"project"`
	Resource string                 `json:"resource"`
	State    string                 `json:"state"`
	Reason   string                 `json:"reason,omitempty"`
	Owners   []PlanContextLockOwner `json:"owners"`
}

// PlanContextBinding resolves a GitHub repository using the organisation
// headers and the repository's current active installation.
func (db *Database) PlanContextBinding(ctx context.Context, orgExternalID, orgSource string, repoID uint) (PlanContextBinding, error) {
	var binding PlanContextBinding
	if repoID == 0 || orgExternalID == "" || orgSource == "" {
		return binding, ErrPlanContextBinding
	}
	result := db.GormDB.WithContext(ctx).Raw(`
        SELECT r.id AS repo_id, r.organisation_id, r.repo_full_name AS full_name,
               r.github_app_id AS app_id, r.github_app_installation_id AS installation_id
        `+activeCommandRepo+`
        AND r.id = ? AND o.external_id = ? AND o.external_source = ?
        AND NOT EXISTS (SELECT 1 FROM github_app_installation_links link
            WHERE link.github_installation_id = r.github_app_installation_id
            AND link.organisation_id IS DISTINCT FROM r.organisation_id
            AND link.status = ? AND link.deleted_at IS NULL)`,
		GithubAppInstallActive, GithubAppInstallationLinkActive, repoID, orgExternalID, orgSource,
		GithubAppInstallationLinkActive).Scan(&binding)
	if result.Error != nil {
		return PlanContextBinding{}, result.Error
	}
	if result.RowsAffected != 1 || !binding.valid() {
		return PlanContextBinding{}, ErrPlanContextBinding
	}
	return binding, nil
}

func (binding PlanContextBinding) valid() bool {
	return binding.RepoID > 0 && binding.OrganisationID > 0 && binding.AppID > 0 &&
		binding.InstallationID > 0 && len(binding.FullName) <= 256 && planContextRepoName.MatchString(binding.FullName)
}

// ValidPlanContextProjectName reports whether a name can be read as an exact project key.
func ValidPlanContextProjectName(project string) bool {
	return len(project) <= MaxPlanContextProjectBytes && utf8.ValidString(project) && strings.TrimSpace(project) != "" &&
		!strings.ContainsRune(project, '#') && !strings.ContainsFunc(project, unicode.IsControl)
}

// PlanContextLocks revalidates the repository binding and observes exact lock
// resources in one read-only snapshot. Include any extra names in projects,
// even if a newer configuration has removed them.
func (db *Database) PlanContextLocks(ctx context.Context, orgExternalID, orgSource string, expected PlanContextBinding, projects []string) ([]PlanContextLock, error) {
	if !expected.valid() {
		return nil, ErrPlanContextBinding
	}
	if len(projects) > MaxPlanContextLockResources {
		return nil, ErrPlanContextLockLimit
	}
	projects = slices.Clone(projects)
	slices.Sort(projects)
	projects = slices.Compact(projects)
	locks := make([]PlanContextLock, 0, len(projects))
	resources := make([]string, 0, len(projects))
	for _, project := range projects {
		if len(project) > MaxPlanContextProjectBytes {
			return nil, ErrPlanContextLockLimit
		}
		if !ValidPlanContextProjectName(project) {
			return nil, ErrPlanContextLockScope
		}
		resource := locking.ProjectLockResource(expected.FullName, project)
		resources = append(resources, resource)
		locks = append(locks, PlanContextLock{Project: project, Resource: resource})
	}

	err := db.GormDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		current, err := (&Database{GormDB: tx}).PlanContextBinding(ctx, orgExternalID, orgSource, expected.RepoID)
		if err != nil {
			return err
		}
		if current != expected {
			return ErrPlanContextBinding
		}
		if len(resources) == 0 {
			return nil
		}
		return readPlanContextLockRows(tx, expected.OrganisationID, resources, locks)
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return locks, nil
}

// Two active rows prove ambiguity. Once observed, additional rows cannot
// change the result or authorize any owner details. Match globally to preserve
// the writer's exact key semantics even when an unrelated organisation has a row.
const planContextLockQuery = `
    SELECT requested.resource, matched.id, matched.organisation_id, matched.lock_id
    FROM json_array_elements_text(CAST(? AS json)) AS requested(resource)
    CROSS JOIN LATERAL (
        SELECT id, organisation_id, lock_id
        FROM digger_locks
        WHERE resource = requested.resource AND deleted_at IS NULL
        LIMIT 2
    ) AS matched`

type planContextLockRow struct {
	Resource       string
	ID             int64
	OrganisationID int64
	LockID         int64
}

func readPlanContextLockRows(tx *gorm.DB, orgID uint, resources []string, locks []PlanContextLock) error {
	keys, err := json.Marshal(resources)
	if err != nil {
		return err
	}
	var rows []planContextLockRow
	if err := tx.Raw(planContextLockQuery, string(keys)).Scan(&rows).Error; err != nil {
		return err
	}
	byResource := make(map[string][]planContextLockRow, len(resources))
	for _, row := range rows {
		byResource[row.Resource] = append(byResource[row.Resource], row)
	}
	for index := range locks {
		classifyPlanContextLock(orgID, &locks[index], byResource[locks[index].Resource])
	}
	return nil
}

func classifyPlanContextLock(orgID uint, lock *PlanContextLock, rows []planContextLockRow) {
	lock.Owners = []PlanContextLockOwner{}
	switch {
	case len(rows) == 0:
		lock.State = "unlocked"
	case len(rows) > 1:
		lock.State = "ambiguous"
		lock.Reason = "duplicate_live_rows"
	case rows[0].OrganisationID > 0 && uint(rows[0].OrganisationID) != orgID:
		lock.State = "unknown"
		lock.Reason = "foreign_organisation"
	case rows[0].OrganisationID <= 0 || rows[0].ID <= 0 || rows[0].LockID <= 0 || rows[0].LockID > math.MaxInt32:
		lock.State = "unknown"
		lock.Reason = "invalid_owner"
	default:
		lock.State = "held"
		lock.Owners = append(lock.Owners, PlanContextLockOwner{RowID: uint(rows[0].ID), PRNumber: int(rows[0].LockID)})
	}
}
