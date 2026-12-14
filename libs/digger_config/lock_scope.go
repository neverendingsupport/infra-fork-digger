package digger_config

import (
	"errors"
	"fmt"
	"slices"
)

type LockScope string

// LockScopeProject locks only the projects a PR impacts.
const LockScopeProject LockScope = "project"

// LockScopeRepository locks every configured project once a PR impacts any.
const LockScopeRepository LockScope = "repository"

// Digger generates Terragrunt projects only for the directories a PR changes,
// so those configurations have no fixed set of projects to lock.
var errRepositoryScopeGeneratedTerragrunt = errors.New("lock_scope: repository doesn't support generated Terragrunt projects")

func ValidateLockScope(scope string) error {
	switch LockScope(scope) {
	case LockScopeProject, LockScopeRepository:
		return nil
	default:
		return fmt.Errorf("invalid lock_scope: %v, valid values are: %v, %v", scope, LockScopeProject, LockScopeRepository)
	}
}

func validateLockScopeProjects(scope LockScope, generate *GenerateProjectsConfigYaml) error {
	if scope != LockScopeRepository || generate == nil {
		return nil
	}
	if generate.Terragrunt || generate.TerragruntParsingConfig != nil ||
		slices.ContainsFunc(generate.Blocks, func(b BlockYaml) bool { return b.Terragrunt }) {
		return errRepositoryScopeGeneratedTerragrunt
	}
	return nil
}

// LockProjects returns the projects a PR locks or unlocks for impacted. With
// repository scope, the PR's own projects come first, so a conflict with a PR
// that holds the repository names a project this PR changes.
func (c *DiggerConfig) LockProjects(impacted []Project) []Project {
	if c.LockScope != LockScopeRepository || len(impacted) == 0 {
		return impacted
	}
	locked := slices.Clone(impacted)
	for _, project := range c.Projects {
		if !slices.ContainsFunc(impacted, func(p Project) bool { return p.Name == project.Name }) {
			locked = append(locked, project)
		}
	}
	return locked
}
