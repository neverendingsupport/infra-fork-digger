package config

import (
	"errors"
	"os"
	"regexp"
)

const (
	SandboxWorkflowRepository   = "neverendingsupport/infra-digger-sandbox"
	SandboxWorkflowRepositoryID = 1417342376
	SandboxWorkflowAppID        = 5242874
	SandboxWorkflowInstallation = 171074811
	SandboxWorkflowFile         = "protected-sandbox.yml"
	SandboxWorkflowBranch       = "main"
	SandboxWorkflowBranchPrefix = "test/pgqueuer-canary/"
	SandboxLegacyWorkflowFile   = "digger_workflow.yml"
)

var sandboxWorkflowGitObject = regexp.MustCompile(`^[a-f0-9]{40}$`)

// SandboxWorkflowBlob is the reviewed workflow blob. An unset pin keeps the
// existing dispatcher, so an isolated backend can qualify this mode first.
func SandboxWorkflowBlob() (string, error) {
	blob := os.Getenv("DIGGER_SANDBOX_PROTECTED_WORKFLOW_BLOB")
	if blob != "" && !sandboxWorkflowGitObject.MatchString(blob) {
		return "", errors.New("invalid sandbox workflow blob")
	}
	return blob, nil
}

func IsSandboxWorkflowGitObject(value string) bool {
	return sandboxWorkflowGitObject.MatchString(value)
}

func IsSandboxWorkflowProject(name string) bool {
	return name == "pgqueuer-canary-a" || name == "pgqueuer-canary-b"
}
