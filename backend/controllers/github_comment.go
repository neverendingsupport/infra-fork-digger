package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"

	"github.com/diggerhq/digger/backend/ci_backends"
	config2 "github.com/diggerhq/digger/backend/config"
	locking2 "github.com/diggerhq/digger/backend/locking"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/segment"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/apply_requirements"
	"github.com/diggerhq/digger/libs/ci/generic"
	github2 "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/comment_utils/reporting"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/go-github/v61/github"
	"github.com/samber/lo"
)

func handleIssueCommentEvent(ctx context.Context, gh utils.GithubClientProvider, payload *github.IssueCommentEvent, ciBackendProvider ci_backends.CiBackendProvider, appId int64, postCommentHooks []IssueCommentHook) error {
	defer func() {
		if r := recover(); r != nil {
			stack := string(debug.Stack())
			slog.Error("Recovered from panic in handleIssueCommentEvent", "error", r, slog.Group("stack"))
			fmt.Printf("Stack trace:\n%s\n", stack)
		}
	}()

	installationId := *payload.Installation.ID
	repoName := *payload.Repo.Name
	repoOwner := *payload.Repo.Owner.Login
	repoFullName := *payload.Repo.FullName
	cloneURL := *payload.Repo.CloneURL
	issueNumber := *payload.Issue.Number

	if payload.Installation == nil {
		slog.Error("Installation is nil in payload", "issueNumber", issueNumber)
		return fmt.Errorf("installation is missing from payload")
	}

	installationId = *payload.Installation.ID
	repoName = *payload.Repo.Name
	repoOwner = *payload.Repo.Owner.Login
	repoFullName = *payload.Repo.FullName
	cloneURL = *payload.Repo.CloneURL
	issueNumber = *payload.Issue.Number
	isDraft := payload.Issue.GetDraft()
	userCommentId := *payload.GetComment().ID
	actor := *payload.Sender.Login
	var vcsActorID string = ""
	if payload.Sender != nil && payload.Sender.Email != nil {
		vcsActorID = *payload.Sender.Email
	} else if payload.Sender != nil && payload.Sender.Login != nil {
		vcsActorID = *payload.Sender.Login
	}
	commentBody := *payload.Comment.Body
	defaultBranch := *payload.Repo.DefaultBranch
	isPullRequest := payload.Issue.IsPullRequest()
	labels := payload.Issue.Labels
	prLabelsStr := lo.Map(labels, func(label *github.Label, i int) string {
		return *label.Name
	})

	slog.Info("Processing issue comment event",
		slog.Group("repository",
			slog.String("fullName", repoFullName),
			slog.String("owner", repoOwner),
			slog.String("name", repoName),
		),
		"issueNumber", issueNumber,
		"actor", actor,
		"isPullRequest", isPullRequest,
		"commentId", userCommentId,
		"installationId", installationId,
		"action", *payload.Action,
	)

	if !isPullRequest {
		slog.Info("Comment not on pull request, ignoring", "issueNumber", issueNumber)
		return nil
	}

	link, err := models.DB.GetGithubAppInstallationLink(installationId)
	if err != nil {
		slog.Error("Error getting GitHub app installation link",
			"installationId", installationId,
			"error", err,
		)
		return fmt.Errorf("error getting github app link")
	}
	if link == nil {
		slog.Error("GitHub app installation link not found",
			"installationId", installationId,
			"issueNumber", issueNumber,
		)
		return fmt.Errorf("GitHub App installation not found for installation ID %d. Please ensure the GitHub App is properly installed on the repository and the installation process completed successfully", installationId)
	}
	orgId := link.OrganisationId

	if *payload.Action != "created" {
		slog.Info("Comment action is not 'created', ignoring",
			"action", *payload.Action,
			"issueNumber", issueNumber,
		)
		return nil
	}

	cleanedComment := strings.TrimSpace(strings.ToLower(commentBody))
	if !strings.HasPrefix(cleanedComment, "digger") {
		slog.Info("Comment is not a Digger command, ignoring",
			"issueNumber", issueNumber,
			"commentBody", commentBody,
		)
		return nil
	}

	ghService, _, ghServiceErr := utils.GetGithubService(gh, installationId, repoFullName, repoOwner, repoName)
	if ghServiceErr != nil {
		slog.Error("Error getting GitHub service",
			"installationId", installationId,
			"repoFullName", repoFullName,
			"issueNumber", issueNumber,
			"error", ghServiceErr,
		)
		return fmt.Errorf("error getting ghService to post error comment")
	}

	commentReporterManager := utils.InitCommentReporterManager(ghService, issueNumber)
	if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
		_, err := commentReporterManager.UpdateComment(":construction_worker: Digger starting....")
		if err != nil {
			slog.Error("Error initializing comment reporter",
				"issueNumber", issueNumber,
				"error", err,
			)
			return fmt.Errorf("error initializing comment reporter")
		}
	}

	slog.Info("Loading Digger config for PR",
		"issueNumber", issueNumber,
		"repoFullName", repoFullName,
		"orgId", orgId,
	)

	org, err := models.DB.GetOrganisationById(orgId)
	if err != nil || org == nil {
		slog.Error("Error getting organisation",
			"orgId", orgId,
			"error", err)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Failed to get organisation by ID"))
		return fmt.Errorf("error getting organisation")
	}

	diggerCommand, err := scheduler.GetCommandFromComment(commentBody)
	if err != nil {
		commentReporterManager.UpdateComment(":x: Could not recognize the Digger command.")
		return err
	}
	repoID := payload.GetRepo().GetID()
	live, err := readPRWorkState(ctx, ghService, repoFullName, repoID, issueNumber)
	if err != nil {
		return err
	}
	scope := models.PRUnlockScope{OrganisationID: orgId, InstallationID: installationId, Repo: repoFullName, Number: issueNumber}
	if live.GetState() == "closed" {
		if *diggerCommand != scheduler.DiggerCommandUnlock {
			slog.Info("Ignoring command for a closed PR", "repo", repoFullName, "pr", issueNumber, "command", *diggerCommand)
			return nil
		}
		// A closed PR's unlock reads only the head commit's policy, so it
		// works without the branch and can't resolve -d or --layer.
		flags, err := generic.ParseDiggerUnlockFlags(commentBody)
		if err != nil {
			return reportPRUnlock(&commentReporterManager, 0, err)
		}
		if len(flags.Directories) > 0 || flags.Layer >= 0 {
			return reportPRUnlock(&commentReporterManager, 0, errors.New("on a closed PR, use a bare `digger unlock` or `-p` with project names"))
		}
		if len(flags.Projects) > 0 {
			scope.Projects = flags.Projects
		}
		policy, err := readPRUnlockPolicy(ctx, ghService, live.GetHead().GetSHA())
		if errors.Is(err, errPRPolicyInvalid) {
			// Bots need a trusted App ID from the policy. People need only write access.
			policy, err = &digger_config.DiggerConfig{}, nil
		}
		if err != nil {
			return reportPRUnlock(&commentReporterManager, 0, err)
		}
		count, err := authorizedCommentPRUnlock(ctx, ghService, scope, repoID, live, payload, policy)
		return reportPRUnlock(&commentReporterManager, count, err)
	}

	diggerYmlStr, ghService, config, projectsGraph, prSourceBranch, commitSha, changedFiles, err := getDiggerConfigForPR(gh, orgId, prLabelsStr, installationId, repoFullName, repoOwner, repoName, cloneURL, issueNumber, live)
	if err != nil {
		slog.Error("Error getting Digger config for PR",
			"issueNumber", issueNumber,
			"repoFullName", repoFullName,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Could not load digger config, error: %v", err))
		return fmt.Errorf("error getting digger config")
	}

	if payload.Sender.GetType() == "Bot" {
		if lo.Contains(prLabelsStr, "digger:allowbot") {
			slog.Info("Allowing bot comment due to label override",
				"issueNumber", issueNumber,
				"label", "digger:allowbot",
			)
		} else {
			commentUserID := payload.GetComment().GetUser().GetID()
			if commentUserID == 0 {
				commentUserID = payload.GetSender().GetID()
			}
			if !lo.Contains(config.TrustedAppIDs, commentUserID) {
				slog.Info("Ignoring bot comment from untrusted app",
					"issueNumber", issueNumber,
					"commentUserId", commentUserID,
				)
				return nil
			}
		}
	}

	if *diggerCommand == scheduler.DiggerCommandUnlock {
		flags, err := generic.ParseDiggerUnlockFlags(commentBody)
		if err != nil {
			return reportPRUnlock(&commentReporterManager, 0, err)
		}
		if len(flags.Projects) > 0 || len(flags.Directories) > 0 || flags.Layer >= 0 {
			scope.Projects = append([]string{}, flags.Projects...)
			projects := generic.FilterTargetBranchForImpactedProjects(config.Projects, defaultBranch, live.GetBase().GetRef())
			for _, project := range projects {
				if slices.Contains(flags.Directories, project.Dir) || (flags.Layer >= 0 && int(project.Layer) == flags.Layer) {
					scope.Projects = append(scope.Projects, project.Name)
				}
			}
		}
		count, err := authorizedCommentPRUnlock(ctx, ghService, scope, repoID, live, payload, config)
		return reportPRUnlock(&commentReporterManager, count, err)
	}

	if config.DisableDiggerApplyComment && strings.HasPrefix(cleanedComment, "digger apply") {
		slog.Info("Digger configured to disable apply comment in PRs, ignoring comment", "DisableDiggerApplyComment", config.DisableDiggerApplyComment)
		if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
			commentReporterManager.UpdateComment("Digger configured to disable apply comment in PRs, ignoring comment")
		}
		return nil
	}

	// terraform code generator
	if os.Getenv("DIGGER_GENERATION_ENABLED") == "1" {
		slog.Info("Terraform code generation is enabled",
			"issueNumber", issueNumber,
			"repoFullName", repoFullName,
		)

		err = GenerateTerraformFromCode(payload, commentReporterManager, config, defaultBranch, ghService, repoOwner, repoName, commitSha, issueNumber, prSourceBranch)
		if err != nil {
			slog.Error("Terraform generation failed",
				"issueNumber", issueNumber,
				"repoFullName", repoFullName,
				"error", err,
			)
			return err
		}
	}

	commentIdStr := strconv.FormatInt(userCommentId, 10)
	err = ghService.CreateCommentReaction(commentIdStr, string(github2.GithubCommentEyesReaction))
	if err != nil {
		slog.Warn("Failed to create comment reaction",
			"commentId", commentIdStr,
			"error", err,
		)
	} else {
		slog.Debug("Added eyes reaction to comment", "commentId", commentIdStr)
	}

	commentReporter, err := commentReporterManager.UpdateComment(":construction_worker: Digger starting.... config loaded successfully")
	if err != nil {
		slog.Error("Error initializing comment reporter",
			"issueNumber", issueNumber,
			"error", err,
		)
		return fmt.Errorf("error initializing comment reporter")
	}

	prBranchName, targetBranch := live.GetHead().GetRef(), live.GetBase().GetRef()

	slog.Debug("Retrieved PR branch name",
		"issueNumber", issueNumber,
		"branchName", prBranchName,
	)

	processEventResult, err := generic.ProcessIssueCommentEvent(issueNumber, config, projectsGraph, ghService)
	if err != nil {
		slog.Error("Error processing issue comment event",
			"issueNumber", issueNumber,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error processing event: %v", err))
		return fmt.Errorf("error processing event")
	}
	impactedProjectsSourceMapping := processEventResult.ImpactedProjectsSourceMapping
	allImpactedProjects := processEventResult.AllImpactedProjects

	// Persist detection run (append-only) for issue comment events using full impacted set
	var csha string
	if commitSha != nil {
		csha = *commitSha
	}
	recordDetectionRun(
		orgId,
		repoFullName,
		issueNumber,
		"issue_comment",
		"comment",
		csha,
		defaultBranch,
		targetBranch,
		prLabelsStr,
		changedFiles,
		allImpactedProjects,
		impactedProjectsSourceMapping,
	)

	impactedProjectsForComment, err := generic.CommentLockProjects(allImpactedProjects, commentBody, defaultBranch, targetBranch)
	if err != nil {
		slog.Error("Error filtering out projects from comment",
			"issueNumber", issueNumber,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error filtering out projects from comment: %v", err))
		return fmt.Errorf("error filtering out projects from comment")
	}

	slog.Info("Issue comment event processed successfully",
		"issueNumber", issueNumber,
		"impactedProjectCount", len(impactedProjectsForComment),
		"allImpactedProjectsCount", len(allImpactedProjects),
	)

	jobs, coverAllImpactedProjects, err := generic.ConvertIssueCommentEventToJobs(repoFullName, actor, issueNumber, commentBody, impactedProjectsForComment, allImpactedProjects, config.Workflows, prBranchName, defaultBranch, false)
	if err != nil {
		slog.Error("Error converting event to jobs",
			"issueNumber", issueNumber,
			"impactedProjectCount", len(impactedProjectsForComment),
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error converting event to jobs: %v", err))
		return fmt.Errorf("error converting event to jobs")
	}

	slog.Info("Issue comment event converted to jobs successfully",
		"issueNumber", issueNumber,
		"jobCount", len(jobs),
	)

	// impacted projects should have already been populated in the database by here since the PR open would have
	// populated them, but just in case (disabled pr events or a long old pr before this change was deployed)
	// we will populate them if they did not exist
	dbImpactedProjects, err := models.DB.GetImpactedProjects(repoFullName, *commitSha)
	if len(dbImpactedProjects) == 0 {
		for _, impactedProject := range allImpactedProjects {
			_, err = models.DB.CreateImpactedProject(repoFullName, *commitSha, impactedProject.Name, &prBranchName, &issueNumber)
			if err != nil {
				commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error failed to update internal record of impacted projects %v", err))
				return err
			}
		}
	}

	// if flag set we dont allow more projects impacted than the number of changed files in PR (safety check)
	if config2.LimitByNumOfFilesChanged() {
		if len(impactedProjectsForComment) > len(changedFiles) {
			slog.Error("Number of impacted projects exceeds number of changed files",
				"issueNumber", issueNumber,
				"impactedProjectCount", len(impactedProjectsForComment),
				"changedFileCount", len(changedFiles),
			)

			commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error the number impacted projects %v exceeds number of changed files: %v", len(impactedProjectsForComment), len(changedFiles)))

			slog.Debug("Detailed event information",
				slog.Group("details",
					slog.Any("changedFiles", changedFiles),
					slog.Int("configLength", len(diggerYmlStr)),
					slog.Int("impactedProjectCount", len(impactedProjectsForComment)),
				),
			)

			return fmt.Errorf("error processing event")
		}
	}

	maxImpactedProjectsPerChange := config2.MaxImpactedProjectsPerChange()
	hasForceLabel := slices.Contains(prLabelsStr, "digger:force")
	if len(impactedProjectsForComment) > maxImpactedProjectsPerChange && !hasForceLabel {
		slog.Error("Number of impacted projects exceeds number of changed files",
			"prNumber", issueNumber,
			"impactedProjectCount", len(impactedProjectsForComment),
			"changedFileCount", len(changedFiles),
		)

		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error the number impacted projects %v exceeds Max allowed ImpactedProjectsPerChange: %v, we set this limit to protect against hitting github API limits. Add the 'digger:force' label to bypass this limit.", len(impactedProjectsForComment), maxImpactedProjectsPerChange))

		slog.Debug("Detailed event information",
			slog.Group("details",
				slog.Any("changedFiles", changedFiles),
				slog.Int("configLength", len(diggerYmlStr)),
				slog.Int("impactedProjectCount", len(impactedProjectsForComment)),
			),
		)
		return fmt.Errorf("error processing event")
	}

	if hasForceLabel && len(impactedProjectsForComment) > maxImpactedProjectsPerChange {
		slog.Warn("Bypassing impacted projects limit due to digger:force label",
			"prNumber", issueNumber,
			"impactedProjectCount", len(impactedProjectsForComment),
			"maxAllowed", maxImpactedProjectsPerChange,
		)
	}

	if !config.AllowDraftPRs && isDraft {
		slog.Info("Draft PRs are disabled, skipping",
			"issueNumber", issueNumber,
			"isDraft", isDraft,
		)

		if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
			// This one is for aggregate reporting
			commentReporterManager.UpdateComment(":construction_worker: Ignoring event as it is a draft and draft PRs are configured to be ignored")
		}

		return nil
	}

	qualifiedApplyComment := *diggerCommand == scheduler.DiggerCommandApply && qualifyApplyComment(payload)
	if qualifiedApplyComment {
		mergeable, snapshot, mergeErr := ghService.MergeabilitySnapshot(issueNumber)
		if mergeErr != nil {
			err = fmt.Errorf("error checking if PR is mergeable")
		} else {
			err = apply_requirements.CheckWithMergeability(ghService, impactedProjectsForComment, jobs, issueNumber, *prSourceBranch, targetBranch, mergeable)
		}
		if err != nil {
			if saveErr := recordApplyRejection(payload, orgId, appId, *commitSha, snapshot, err); saveErr != nil {
				slog.Error("digger.apply.rejection_unavailable", "commentId", userCommentId, "error", saveErr)
			}
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: Could not proceed with apply since apply requirements checks have failed: %v", err))
			return nil
		}
	}

	workDB, releasePRWork, err := acquirePRWork(ctx, orgId, repoFullName, issueNumber)
	if err != nil {
		return err
	}
	defer releasePRWork()
	current, err := readPRWorkState(ctx, ghService, repoFullName, repoID, issueNumber)
	if err != nil {
		return err
	}
	if current.GetState() != "open" || current.GetHead().GetSHA() != *commitSha {
		slog.Info("Ignoring a command after its PR state changed", "repo", repoFullName, "pr", issueNumber, "command", *diggerCommand)
		return nil
	}
	commentParts, _, _ := generic.ParseDiggerCommentFlags(commentBody)
	force := commentParts != nil && commentParts.Force
	duplicateMsg, _, releaseCommandLock := guardDuplicateCommand(*diggerCommand, force, repoFullName, issueNumber, *commitSha, impactedProjectsForComment)
	defer releaseCommandLock()
	if duplicateMsg != "" {
		commentReporterManager.UpdateComment(duplicateMsg)
		return nil
	}

	if *diggerCommand == scheduler.DiggerCommandApply {
		source, err := githubCommandSource(payload)
		if err != nil {
			return err
		}
		admitted, err := workDB.AdmitCommentCommand(*source)
		if err != nil {
			slog.Error("digger.apply.admission_failed", "commentId", userCommentId, "error", err)
			return err
		}
		if !admitted {
			slog.Info("digger.apply.redelivery_fenced", "commentId", userCommentId, "issueNumber", issueNumber)
			return nil
		}
	}

	// perform unlocking in backend
	if *diggerCommand == scheduler.DiggerCommandPlan {
		err = performCommentPlanLocksOn(ctx, workDB, payload, orgId, appId, ghService, *commitSha, config, impactedProjectsForComment, jobs)
		if errors.Is(err, errCommentPlanFenced) {
			slog.Info("digger.plan.redelivery_fenced", "commentId", userCommentId, "issueNumber", issueNumber)
			return nil
		}
	} else {
		err = locking2.PerformPRLockingActionOn(workDB, config, orgId, githubExplicitLockRelease{ghService}, repoFullName, issueNumber, impactedProjectsForComment, *diggerCommand, nil)
	}
	if err != nil {
		slog.Error("Failed to perform lock action",
			"issueNumber", issueNumber,
			"command", *diggerCommand,
			"error", err,
		)
		commentReporterManager.UpdateComment(locking2.LockFailureComment(err))
		return fmt.Errorf("failed perform lock action: %v", err)
	}

	if *diggerCommand == scheduler.DiggerCommandLock {
		commentReporterManager.UpdateComment(":white_check_mark: Command lock completed successfully")
		return nil
	}

	// Sources outside the receipt cutover keep the original lock-before-check behavior.
	if *diggerCommand == scheduler.DiggerCommandApply && !qualifiedApplyComment {
		if err := apply_requirements.CheckApplyRequirements(ghService, impactedProjectsForComment, jobs, issueNumber, *prSourceBranch, targetBranch); err != nil {
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: Could not proceed with apply since apply requirements checks have failed: %v", err))
			return nil
		}
	}

	err = utils.ReportInitialJobsStatus(commentReporter, jobs)
	if err != nil {
		slog.Error("Failed to comment initial status for jobs",
			"issueNumber", issueNumber,
			"jobCount", len(jobs),
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Failed to comment initial status for jobs: %v", err))
		return fmt.Errorf("failed to comment initial status for jobs")
	}

	if len(jobs) == 0 {
		slog.Info("No projects impacted, succeeding",
			"issueNumber", issueNumber,
			"command", *diggerCommand,
		)
		// This one is for aggregate reporting
		//err = utils.SetPRCommitStatusForJobs(ghService, issueNumber, jobs)
		_, _, err = utils.SetPRCheckForJobs(ghService, issueNumber, jobs, *commitSha, repoName, repoOwner)
		return nil
	}

	// If we reach here then we have created a comment that would have led to more events
	segment.Track(*org, repoOwner, vcsActorID, "github", "issue_digger_comment", map[string]string{"comment": commentBody})

	//err = utils.SetPRCommitStatusForJobs(ghService, issueNumber, jobs)
	batchCheckRunData, jobCheckRunDataMap, err := utils.SetPRCheckForJobs(ghService, issueNumber, jobs, *commitSha, repoName, repoOwner)
	if err != nil {
		slog.Error("Error setting status for PR",
			"issueNumber", issueNumber,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: error setting status for PR: %v", err))
		return fmt.Errorf("error setting status for PR: %v", err)
	}

	slog.Debug("Preparing job and project maps",
		"issueNumber", issueNumber,
		"projectCount", len(impactedProjectsForComment),
		"jobCount", len(jobs),
	)

	impactedProjectsMap := make(map[string]digger_config.Project)
	for _, p := range impactedProjectsForComment {
		impactedProjectsMap[p.Name] = p
	}

	// Compute teams, approvals, and approval_teams for policy evaluation
	err = populatePolicyFieldsForJobs(ghService, ghService, jobs, repoOwner, issueNumber)
	if err != nil {
		slog.Error("Error populating policy fields for jobs",
			"issueNumber", issueNumber,
			"error", err,
		)
		// Don't fail the entire process, just log the error
		// The CLI will use empty values if these aren't populated
	}

	impactedProjectsJobMap := make(map[string]scheduler.Job)
	for _, j := range jobs {
		impactedProjectsJobMap[j.ProjectName] = j
	}

	reporterCommentId, err := strconv.ParseInt(commentReporter.CommentId, 10, 64)
	if err != nil {
		slog.Error("Error parsing comment ID",
			"commentId", commentReporter.CommentId,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: could not handle commentId: %v", err))
		return fmt.Errorf("comment reporter error: %v", err)
	}

	var aiSummaryCommentId = ""
	if config.Reporting.AiSummary {
		slog.Info("Creating AI summary comment", "issueNumber", issueNumber)
		aiSummaryComment, err := ghService.PublishComment(issueNumber, "AI Summary will be posted here after completion")
		if err != nil {
			slog.Error("Could not post AI summary comment",
				"issueNumber", issueNumber,
				"error", err,
			)
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: could not post ai comment summary comment id: %v", err))
			return fmt.Errorf("could not post ai summary comment: %v", err)
		}
		aiSummaryCommentId = aiSummaryComment.Id
		slog.Debug("Created AI summary comment", "commentId", aiSummaryCommentId)
	}

	reporterType := "lazy"
	if config.Reporting.CommentsEnabled == false {
		reporterType = "noop"
	}

	slog.Info("Converting jobs to Digger jobs",
		"issueNumber", issueNumber,
		"command", *diggerCommand,
		"jobCount", len(impactedProjectsJobMap),
	)

	origin, err := githubCommandSource(payload)
	if err != nil {
		slog.Error("Could not record command source", "issueNumber", issueNumber,
			"commentId", userCommentId, "error", err)
		return fmt.Errorf("record GitHub command source: %w", err)
	}

	batchId, _, err := utils.ConvertJobsToDiggerJobsOn(workDB, *diggerCommand, reporterType, "github", orgId, impactedProjectsJobMap, impactedProjectsMap, projectsGraph, installationId, *prSourceBranch, issueNumber, repoOwner, repoName, repoFullName, *commitSha, &reporterCommentId, diggerYmlStr, 0, aiSummaryCommentId, config.ReportTerraformOutputs, coverAllImpactedProjects, nil, batchCheckRunData, jobCheckRunDataMap, origin)
	if err != nil {
		slog.Error("Error converting jobs to Digger jobs",
			"issueNumber", issueNumber,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: ConvertJobsToDiggerJobs error: %v", err))
		return fmt.Errorf("error converting jobs")
	}
	releasePRWork()
	releaseCommandLock()

	slog.Info("Successfully created batch for jobs",
		"issueNumber", issueNumber,
		"batchId", batchId,
	)

	batch, err := models.DB.GetDiggerBatch(batchId)
	if err != nil {
		slog.Error("Error getting Digger batch",
			"batchId", batchId,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Could not retrieve created batch: %v", err))
		return fmt.Errorf("error getting digger batch")
	}

	if config.CommentRenderMode == digger_config.CommentRenderModeGroupByModule &&
		(*diggerCommand == scheduler.DiggerCommandPlan || *diggerCommand == scheduler.DiggerCommandApply) {

		slog.Info("Using GroupByModule render mode for comments", "issueNumber", issueNumber)

		sourceDetails, err := reporting.PostInitialSourceComments(ghService, issueNumber, impactedProjectsSourceMapping)
		if err != nil {
			slog.Error("Error posting initial source comments",
				"issueNumber", issueNumber,
				"error", err,
			)
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: PostInitialSourceComments error: %v", err))
			return fmt.Errorf("error posting initial comments")
		}

		batch.SourceDetails, err = json.Marshal(sourceDetails)
		if err != nil {
			slog.Error("Error marshalling source details",
				"batchId", batchId,
				"error", err,
			)
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: json Marshal error: %v", err))
			return fmt.Errorf("error marshalling sourceDetails")
		}

		err = models.DB.UpdateDiggerBatch(batch)
		if err != nil {
			slog.Error("Error updating Digger batch",
				"batchId", batchId,
				"error", err,
			)
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: UpdateDiggerBatch error: %v", err))
			return fmt.Errorf("error updating digger batch")
		}
		slog.Debug("Successfully updated batch with source details", "batchId", batchId)
	}

	slog.Info("Getting CI backend",
		"issueNumber", issueNumber,
		"repoFullName", repoFullName,
	)

	ciBackend, err := ciBackendProvider.GetCiBackend(
		ci_backends.CiBackendOptions{
			GithubClientProvider: gh,
			GithubInstallationId: installationId,
			GithubAppId:          appId,
			RepoName:             repoName,
			RepoOwner:            repoOwner,
			RepoFullName:         repoFullName,
		},
	)
	if err != nil {
		slog.Error("Error getting CI backend",
			"issueNumber", issueNumber,
			"repoFullName", repoFullName,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: GetCiBackend error: %v", err))
		return fmt.Errorf("error fetching ci backed %v", err)
	}

	segment.Track(*org, repoOwner, vcsActorID, "github", "backend_trigger_job", map[string]string{
		"comment": commentBody,
	})

	slog.Info("Triggering Digger jobs",
		"issueNumber", issueNumber,
		"batchId", batchId,
		"repoFullName", repoFullName,
	)

	err = TriggerDiggerJobs(ciBackend, repoFullName, repoOwner, repoName, batchId, issueNumber, ghService, gh)
	if err != nil {
		slog.Error("Error triggering Digger jobs",
			"issueNumber", issueNumber,
			"batchId", batchId,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: TriggerDiggerJobs error: %v", err))
		return fmt.Errorf("error triggering Digger Jobs")
	}

	if len(postCommentHooks) > 0 {
		slog.Info("Executing issue comment event post hooks",
			"hookCount", len(postCommentHooks),
			"issueNumber", issueNumber,
		)

		for i, hook := range postCommentHooks {
			slog.Debug("Executing post comment hook", "hookIndex", i, "issueNumber", issueNumber)
			err := hook(gh, payload, ciBackendProvider)
			if err != nil {
				slog.Error("Error in post comment hook",
					"hookIndex", i,
					"issueNumber", issueNumber,
					"error", err,
				)
				return fmt.Errorf("error during postevent hooks: %v", err)
			}
		}

		slog.Debug("Successfully executed all post comment hooks", "issueNumber", issueNumber)
	}

	slog.Info("Successfully processed issue comment event",
		"issueNumber", issueNumber,
		"batchId", batchId,
		"repoFullName", repoFullName,
	)

	return nil
}
