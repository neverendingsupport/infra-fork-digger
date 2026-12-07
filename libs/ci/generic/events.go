package generic

import (
	"context"
	"fmt"
	"github.com/diggerhq/digger/libs/ci"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/dominikbraun/graph"
	"github.com/samber/lo"
	"strings"
)

func GetRunEnvVars(defaultBranch string, prBranch string, projectName string, projectDir string) map[string]string {
	return map[string]string{
		"DEFAULT_BRANCH": defaultBranch,
		"PR_BRANCH":      prBranch,
		"PROJECT_NAME":   projectName,
		"PROJECT_DIR":    projectDir,
	}
}

type ProcessIssueCommentEventResult struct {
	// this represents the projects that need to be planned/ applied for this comment
	ImpactedProjectsSourceMapping map[string]digger_config.ProjectToSourceMapping
	PRNumber                      int
	// this represents all projects impacted by the PR based on changed files
	AllImpactedProjects []digger_config.Project
}

func ProcessIssueCommentEvent(prNumber int, diggerConfig *digger_config.DiggerConfig, dependencyGraph graph.Graph[string, digger_config.Project], ciService ci.PullRequestService) (*ProcessIssueCommentEventResult, error) {
	changedFiles, err := ciService.GetChangedFiles(prNumber)

	if err != nil {
		return &ProcessIssueCommentEventResult{}, fmt.Errorf("could not get changed files")
	}

	impactedProjects, impactedProjectsSourceMapping, err := ImpactedProjectsForFiles(context.Background(), diggerConfig, dependencyGraph, changedFiles, "", nil)
	if err != nil {
		return nil, err
	}

	return &ProcessIssueCommentEventResult{
		impactedProjectsSourceMapping,
		prNumber,
		impactedProjects,
	}, nil

}

// ImpactedProjectsForFiles filters the PR event's target branch before expanding
// hard dependencies. Comments defer branch filtering until after command selection.
func ImpactedProjectsForFiles(ctx context.Context, config *digger_config.DiggerConfig, dependencies graph.Graph[string, digger_config.Project], files []string, defaultBranch string, prTargetBranch *string) ([]digger_config.Project, map[string]digger_config.ProjectToSourceMapping, error) {
	projects, locations, err := config.GetModifiedProjectsContext(ctx, files)
	if err != nil {
		return nil, nil, err
	}
	projects, err = ExpandImpactedProjects(config, dependencies, projects, defaultBranch, prTargetBranch)
	return projects, locations, err
}

// ExpandImpactedProjects preserves the trigger-specific branch filter before dependency expansion.
func ExpandImpactedProjects(config *digger_config.DiggerConfig, dependencies graph.Graph[string, digger_config.Project], projects []digger_config.Project, defaultBranch string, prTargetBranch *string) ([]digger_config.Project, error) {
	var err error
	if prTargetBranch != nil {
		projects = FilterTargetBranchForImpactedProjects(projects, defaultBranch, *prTargetBranch)
	}
	if config.DependencyConfiguration.Mode == digger_config.DependencyConfigurationHard {
		projects, err = FindAllProjectsDependantOnImpactedProjects(projects, dependencies)
	}
	return projects, err
}

func FindAllProjectsDependantOnImpactedProjects(impactedProjects []digger_config.Project, dependencyGraph graph.Graph[string, digger_config.Project]) ([]digger_config.Project, error) {
	impactedProjectsMap := make(map[string]digger_config.Project)
	for _, project := range impactedProjects {
		impactedProjectsMap[project.Name] = project
	}
	visited := make(map[string]bool)
	predecessorMap, err := dependencyGraph.PredecessorMap()
	if err != nil {
		return nil, fmt.Errorf("failed to get predecessor map")
	}
	impactedProjectsWithDependantProjects := make([]digger_config.Project, 0)
	for currentNode := range predecessorMap {
		// find all roots of the graph
		if len(predecessorMap[currentNode]) == 0 {
			err := graph.BFS(dependencyGraph, currentNode, func(node string) bool {
				currentProject, err := dependencyGraph.Vertex(node)
				if err != nil {
					return true
				}
				if _, ok := visited[node]; ok {
					return true
				}
				// add a project if it was impacted
				if _, ok := impactedProjectsMap[node]; ok {
					impactedProjectsWithDependantProjects = append(impactedProjectsWithDependantProjects, currentProject)
					visited[node] = true
					return false
				} else {
					// if a project was not impacted, check if it has a parent that was impacted and add it to the map of impacted projects
					for parent := range predecessorMap[node] {
						if _, ok := impactedProjectsMap[parent]; ok {
							impactedProjectsWithDependantProjects = append(impactedProjectsWithDependantProjects, currentProject)
							impactedProjectsMap[node] = currentProject
							visited[node] = true
							return false
						}
					}
				}
				return false
			})
			if err != nil {
				return nil, err
			}
		}
	}
	return impactedProjectsWithDependantProjects, nil
}

func ConvertIssueCommentEventToJobs(repoFullName string, requestedBy string, prNumber int, commentBody string, impactedProjectsForComment []digger_config.Project, allImpactedProjects []digger_config.Project, workflows map[string]digger_config.Workflow, prBranchName string, defaultBranch string, performEnvVarInterpolation bool) ([]scheduler.Job, bool, error) {
	jobs := make([]scheduler.Job, 0)
	prBranch := prBranchName

	supportedCommands := []string{"digger plan", "digger apply", "digger unlock", "digger lock"}

	coversAllImpactedProjects := true

	runForProjects := impactedProjectsForComment

	coversAllImpactedProjects = len(impactedProjectsForComment) == len(allImpactedProjects)

	diggerCommand := strings.ToLower(commentBody)
	diggerCommand = strings.TrimSpace(diggerCommand)
	var commandToRun string
	isSupportedCommand := false
	for _, command := range supportedCommands {
		if strings.HasPrefix(diggerCommand, command) {
			isSupportedCommand = true
			commandToRun = command
		}
	}
	if !isSupportedCommand {
		return nil, false, fmt.Errorf("command is not supported: %v", diggerCommand)
	}

	jobs, err := CreateJobsForProjects(runForProjects, commandToRun, "issue_comment", repoFullName, requestedBy, workflows, &prNumber, nil, defaultBranch, prBranch, performEnvVarInterpolation)
	if err != nil {
		return nil, false, err
	}

	return jobs, coversAllImpactedProjects, nil

}

func CreateJobsForProjects(projects []digger_config.Project, command string, event string, repoFullName string, requestedBy string, workflows map[string]digger_config.Workflow, issueNumber *int, commitSha *string, defaultBranch string, prBranch string, performEnvVarsInterpolations bool) ([]scheduler.Job, error) {
	jobs := make([]scheduler.Job, 0)

	for _, project := range projects {
		workflow, ok := workflows[project.Workflow]
		if !ok {
			return nil, fmt.Errorf("failed to find workflow config '%s' for project '%s'", project.Workflow, project.Name)
		}

		var skipMerge bool
		if workflow.Configuration != nil {
			skipMerge = workflow.Configuration.SkipMergeCheck
		} else if !lo.Contains(project.ApplyRequirements, digger_config.ApplyRequirementsMergeable) {
			// if mergeable isn't present in apply requirements we also skip merge check for it
			skipMerge = true
		} else {
			skipMerge = false
		}

		stateRole, cmdRole := "", ""
		if project.AwsRoleToAssume != nil {
			if project.AwsRoleToAssume.State != "" {
				stateRole = project.AwsRoleToAssume.State
			}

			if project.AwsRoleToAssume.Command != "" {
				cmdRole = project.AwsRoleToAssume.Command
			}
		}

		runEnvVars := GetRunEnvVars(defaultBranch, prBranch, project.Name, project.Dir)
		stateEnvVars, commandEnvVars := digger_config.CollectTerraformEnvConfig(workflow.EnvVars, performEnvVarsInterpolations)
		StateEnvProvider, CommandEnvProvider := scheduler.GetStateAndCommandProviders(project)
		workspace := project.Workspace
		jobs = append(jobs, scheduler.Job{
			ProjectName:                project.Name,
			ProjectAlias:               project.Alias,
			ProjectDir:                 project.Dir,
			ProjectWorkspace:           workspace,
			ProjectWorkflow:            project.Workflow,
			Terragrunt:                 project.Terragrunt,
			DriftTerragruntParallelism: project.DriftTerragruntParallelism,
			OpenTofu:                   project.OpenTofu,
			Pulumi:                     project.Pulumi,
			Commands:                   []string{command},
			ApplyStage:                 scheduler.ToConfigStage(workflow.Apply),
			PlanStage:                  scheduler.ToConfigStage(workflow.Plan),
			RunEnvVars:                 runEnvVars,
			CommandEnvVars:             commandEnvVars,
			StateEnvVars:               stateEnvVars,
			PullRequestNumber:          issueNumber,
			EventName:                  event, //"issue_comment",
			Namespace:                  repoFullName,
			RequestedBy:                requestedBy,
			StateEnvProvider:           StateEnvProvider,
			CommandEnvProvider:         CommandEnvProvider,
			CommandRoleArn:             cmdRole,
			StateRoleArn:               stateRole,
			CognitoOidcConfig:          project.AwsCognitoOidcConfig,
			SkipMergeCheck:             skipMerge,
		})
	}
	return jobs, nil
}
