package digger_config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const lockScopeProjects = `
projects:
- name: a
  dir: a
`

func TestLockScopeParsing(t *testing.T) {
	for _, tc := range []struct{ name, yaml, want, err string }{
		{name: "default", want: "project"},
		{name: "project", yaml: "lock_scope: project\n", want: "project"},
		{name: "repository", yaml: "lock_scope: repository\n", want: "repository"},
		{name: "invalid", yaml: "lock_scope: repo\n", err: "invalid lock_scope: repo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, _, _, err := LoadDiggerConfigFromString(tc.yaml+lockScopeProjects, "./")
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, LockScope(tc.want), config.LockScope)
		})
	}
}

func TestRepositoryLockScopeRejectsGeneratedTerragrunt(t *testing.T) {
	for name, generate := range map[string]*GenerateProjectsConfigYaml{
		"top level":        {Terragrunt: true},
		"parsing":          {TerragruntParsingConfig: &TerragruntParsingConfig{}},
		"terragrunt block": {Blocks: []BlockYaml{{Include: "dev"}, {Terragrunt: true}}},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ErrorIs(t, validateLockScopeProjects(LockScopeRepository, generate), errRepositoryScopeGeneratedTerragrunt)
			assert.NoError(t, validateLockScopeProjects(LockScopeProject, generate))
		})
	}
	assert.NoError(t, validateLockScopeProjects(LockScopeRepository, &GenerateProjectsConfigYaml{Blocks: []BlockYaml{{Include: "dev"}}}))
}

func TestLockProjects(t *testing.T) {
	a, b, c := Project{Name: "a"}, Project{Name: "b"}, Project{Name: "c"}
	all := []Project{a, b, c}

	assert.Equal(t, []Project{c}, (&DiggerConfig{LockScope: LockScopeProject, Projects: all}).LockProjects([]Project{c}))
	assert.Equal(t, []Project{c}, (&DiggerConfig{Projects: all}).LockProjects([]Project{c}), "an unset scope locks by project")

	repository := &DiggerConfig{LockScope: LockScopeRepository, Projects: all}
	assert.Equal(t, []Project{c, a, b}, repository.LockProjects([]Project{c}), "the PR's own projects come first")
	assert.Equal(t, []Project{b, c, a}, repository.LockProjects([]Project{b, c}))
	assert.Empty(t, repository.LockProjects(nil), "a PR with no impacted projects takes no locks")
	removed := Project{Name: "removed"}
	assert.Equal(t, []Project{removed, a, b, c}, repository.LockProjects([]Project{removed}), "an impacted name missing from the config is still locked")
}
