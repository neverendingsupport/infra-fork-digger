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

	"github.com/diggerhq/digger/backend/ci_backends"
	config2 "github.com/diggerhq/digger/backend/config"
	locking2 "github.com/diggerhq/digger/backend/locking"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/segment"
	"github.com/diggerhq/digger/backend/utils"
	github2 "github.com/diggerhq/digger/libs/ci/github"
	"github.com/diggerhq/digger/libs/comment_utils/reporting"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/diggerhq/digger/libs/locking"
	"github.com/diggerhq/digger/libs/scheduler"
	"github.com/google/go-github/v61/github"
	"github.com/samber/lo"
)

func handlePullRequestEvent(gh utils.GithubClientProvider, payload *github.PullRequestEvent, ciBackendProvider ci_backends.CiBackendProvider, appId int64) error {
	return handleReadyPullRequestEvent(gh, payload, ciBackendProvider, appId, nil)
}

func handleReadyPullRequestEvent(gh utils.GithubClientProvider, payload *github.PullRequestEvent, ciBackendProvider ci_backends.CiBackendProvider, appId int64, ready *models.ReadyPlanAttempt) error {
	defer func() {
		if r := recover(); r != nil {
			stack := string(debug.Stack())
			slog.Error("Recovered from panic in handlePullRequestEvent", "error", r, slog.Group("stack"))
			fmt.Printf("Stack trace:\n%s\n", stack)
		}
	}()

	lifecycleOnly := os.Getenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS") == "1"
	if lifecycleOnly && payload.GetAction() != "closed" {
		slog.Debug("Ignoring pull request event as DIGGER_IGNORE_PULL_REQUEST_EVENTS is set")
		return nil
	}

	installationId := *payload.Installation.ID
	repoName := *payload.Repo.Name
	repoOwner := *payload.Repo.Owner.Login
	repoFullName := *payload.Repo.FullName
	cloneURL := *payload.Repo.CloneURL
	prNumber := *payload.PullRequest.Number
	branch := payload.PullRequest.Head.GetRef()
	action := *payload.Action
	labels := payload.PullRequest.Labels
	var vcsActorId string = ""
	if payload.Sender != nil && payload.Sender.Email != nil {
		vcsActorId = *payload.Sender.Email
	} else if payload.Sender != nil && payload.Sender.Login != nil {
		vcsActorId = *payload.Sender.Login
	}
	prLabelsStr := lo.Map(labels, func(label *github.Label, i int) string {
		return *label.Name
	})

	slog.Info("Processing pull request event",
		slog.Group("repository",
			slog.String("fullName", repoFullName),
			slog.String("owner", repoOwner),
			slog.String("name", repoName),
		),
		"prNumber", prNumber,
		"action", action,
		"branch", branch,
		"eventCommitSha", payload.PullRequest.Head.GetSHA(),
		"eventIsDraft", payload.PullRequest.GetDraft(),
		"labels", prLabelsStr,
		"installationId", installationId,
	)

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
		)
		return fmt.Errorf("github app installation link not found")
	}
	organisationId := link.OrganisationId

	ghService, _, ghServiceErr := utils.GetGithubService(gh, installationId, repoFullName, repoOwner, repoName)
	if ghServiceErr != nil {
		slog.Error("Error getting GitHub service",
			"installationId", installationId,
			"repoFullName", repoFullName,
			"error", ghServiceErr,
		)
		return fmt.Errorf("error getting ghService to post error comment")
	}

	if !slices.Contains([]string{"closed", "opened", "reopened", "synchronize", "converted_to_draft", "ready_for_review"}, action) {
		slog.Info("Ignoring event with action not requiring processing", "action", action, "prNumber", prNumber)
		return nil
	}

	if ready != nil {
		if err := confirmReadyPlanSnapshot(context.Background(), ghService.Client, repoOwner, repoName, ready); err != nil {
			return err
		}
	}

	commentReporterManager := utils.InitCommentReporterManager(ghService, prNumber)
	if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
		_, err := commentReporterManager.UpdateComment(":construction_worker: Digger starting....")
		if err != nil {
			slog.Error("Error initializing comment reporter",
				"prNumber", prNumber,
				"error", err,
			)
			return fmt.Errorf("error initializing comment reporter")
		}
	}

	org, err := models.DB.GetOrganisationById(organisationId)
	if err != nil || org == nil {
		slog.Error("Error getting organisation",
			"orgId", organisationId,
			"error", err)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Failed to get organisation by ID"))
		return fmt.Errorf("error getting organisation")
	}

	ctx := context.Background()
	workDB, releasePRWork, err := acquirePRWork(ctx, organisationId, repoFullName, prNumber)
	if err != nil {
		return err
	}
	defer releasePRWork()
	repoID := payload.GetRepo().GetID()
	live, err := readPRWorkState(ctx, ghService, repoFullName, repoID, prNumber)
	if err != nil {
		return err
	}
	scope := models.PRUnlockScope{OrganisationID: organisationId, InstallationID: installationId, Repo: repoFullName, Number: prNumber}
	if action == "closed" {
		if !samePRClosure(payload.GetPullRequest(), live) {
			slog.Info("Ignoring stale PR close", "repo", repoFullName, "pr", prNumber)
			return nil
		}
		unlockOnly, err := closeIsUnlockOnly(ctx, ghService, live, payload.GetRepo().GetDefaultBranch())
		if err != nil {
			slog.Warn("Could not read a closed PR's close commands; loading its branch config", "repo", repoFullName, "pr", prNumber, "error", err)
		} else if unlockOnly {
			count, err := finishOrRetryPRUnlock(ctx, workDB, ghService, scope, repoID, live, 0)
			return reportPRClose(&commentReporterManager, count, err)
		}
	} else if live.GetState() != "open" {
		slog.Info("Ignoring work for a closed PR", "repo", repoFullName, "pr", prNumber, "action", action)
		return nil
	}

	diggerYmlStr, ghService, config, projectsGraph, _, configSha, changedFiles, err := getDiggerConfigForPR(gh, organisationId, prLabelsStr, installationId, repoFullName, repoOwner, repoName, cloneURL, prNumber, live)
	if err != nil {
		if action == "closed" {
			// Without the branch, none of the close commands can run, so the
			// close only releases the PR's locks.
			originalService, _, serviceErr := utils.GetGithubService(gh, installationId, repoFullName, repoOwner, repoName)
			if serviceErr == nil {
				if deleted, branchErr := prHeadBranchDeleted(ctx, originalService, live); branchErr == nil && deleted {
					slog.Warn("A closed PR's branch is gone, so its close commands can't run; releasing its locks", "repo", repoFullName, "pr", prNumber)
					count, err := finishOrRetryPRUnlock(ctx, workDB, originalService, scope, repoID, live, 0)
					return reportPRClose(&commentReporterManager, count, err)
				}
			}
		}

		// Check if the error is due to missing digger config and the app is installed for all repos
		if errors.Is(err, digger_config.ErrDiggerConfigNotFound) {
			slog.Debug("Digger config not found, checking if app is installed for all repos",
				"prNumber", prNumber,
				"repoFullName", repoFullName,
			)
			isAllRepos, checkErr := utils.IsAllReposInstallation(appId, installationId)
			if checkErr != nil {
				slog.Warn("Failed to check if installation is for all repos",
					"error", checkErr,
				)
			} else if isAllRepos {
				slog.Info("Digger config not found but GitHub App is installed for all repos, skipping error comment",
					"prNumber", prNumber,
					"repoFullName", repoFullName,
				)
				return nil
			}
		}

		slog.Error("Error getting Digger config for PR",
			"prNumber", prNumber,
			"repoFullName", repoFullName,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error loading digger config: %v", err))
		return fmt.Errorf("error getting digger config")
	}

	slog.Info("Successfully loaded Digger config",
		"prNumber", prNumber,
		"repoFullName", repoFullName,
		"configLength", len(diggerYmlStr),
	)

	// Opening as a draft and marking it ready are separate events. A delayed
	// delivery of the original open must not borrow the later Ready state.
	if action == "opened" && payload.PullRequest.GetDraft() && !config.AllowDraftPRs {
		slog.Info("Ignoring PR opened as draft", "repoFullName", repoFullName,
			"prNumber", prNumber, "eventCommitSha", payload.PullRequest.Head.GetSHA())
		if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
			commentReporterManager.UpdateComment(":information_source: This PR was opened as a draft. Digger plans it when it is marked ready for review.")
		}
		return nil
	}

	// ConvertGithubPullRequestEventToJobs would build no jobs for this, but
	// returning now skips impacted-project detection and the check updates
	// that follow an empty job list.
	if action == "ready_for_review" && config.AllowDraftPRs {
		slog.Info("Ignoring ready_for_review, draft PRs are planned on push",
			"prNumber", prNumber,
		)
		if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
			commentReporterManager.UpdateComment(":construction_worker: Ignoring ready for review, as draft PRs were already planned")
		}
		return nil
	}

	// GitHub can send a push and ready_for_review together, and a push's
	// payload can still say draft, so read the draft state as it is now.
	commitSha, isDraft, err := ghService.GetPullRequestHead(prNumber)
	if err != nil {
		slog.Error("Error getting PR head", "prNumber", prNumber, "error", err)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error getting PR head: %v", err))
		return fmt.Errorf("error getting PR head")
	}
	slog.Info("Using current PR head", "prNumber", prNumber, "commitSha", commitSha, "isDraft", isDraft)
	// Run only the commit the sender acted on, with that commit's config, so
	// policy never judges another pusher's commit as the sender's. A newer
	// commit's own push event runs it as its pusher. Closing or converting to
	// draft still releases the PR's locks, which no later event does.
	eventSha := payload.PullRequest.Head.GetSHA()
	if (commitSha != eventSha || commitSha != *configSha) && action != "closed" && action != "converted_to_draft" {
		slog.Info("PR head moved since the event, skipping",
			"prNumber", prNumber,
			"eventCommitSha", eventSha,
			"configCommitSha", *configSha,
			"commitSha", commitSha,
		)
		// A push's event can be skipped as a draft before ready_for_review
		// lands, so say how to plan the new head.
		if action != "synchronize" && commitSha != eventSha {
			commentReporterManager.UpdateComment(fmt.Sprintf(":information_source: This PR moved to %s after this `%s` event, so Digger left that commit to its own push event. If no plan of it starts, comment `digger plan`.", commitSha, action))
		}
		return nil
	}

	impactedProjects, impactedProjectsSourceMapping, _, err := github2.ProcessGitHubPullRequestEvent(payload, config, projectsGraph, ghService)
	if err != nil {
		slog.Error("Error processing GitHub pull request event",
			"prNumber", prNumber,
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error processing event: %v", err))
		return fmt.Errorf("error processing event")
	}

	// Persist detection run (append-only) right after impact calculation
	recordDetectionRun(
		organisationId,
		repoFullName,
		prNumber,
		"pull_request",
		action,
		commitSha,
		*payload.Repo.DefaultBranch,
		payload.PullRequest.Base.GetRef(),
		prLabelsStr,
		changedFiles,
		impactedProjects,
		impactedProjectsSourceMapping,
	)

	jobsForImpactedProjects, coverAllImpactedProjects, err := github2.ConvertGithubPullRequestEventToJobs(payload, impactedProjects, nil, *config, false)
	if err != nil {
		slog.Error("Error converting event to jobs",
			"prNumber", prNumber,
			"impactedProjectCount", len(impactedProjects),
			"error", err,
		)
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error converting event to jobsForImpactedProjects: %v", err))
		return fmt.Errorf("error converting event to jobsForImpactedProjects")
	}

	if len(jobsForImpactedProjects) == 0 {
		// do not report if no projects are impacted to minimise noise in the PR thread
		// TODO use status checks instead: https://github.com/diggerhq/digger/issues/1135
		slog.Info("No projects impacted; not starting any jobs",
			"prNumber", prNumber,
			"repoFullName", repoFullName,
		)
		if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
			// This one is for aggregate reporting
			commentReporterManager.UpdateComment(":construction_worker: No projects impacted")
		}
		_, _, err = utils.SetPRCheckForJobs(ghService, prNumber, jobsForImpactedProjects, commitSha, repoName, repoOwner)
		return nil
	}

	dbImpactedProjects, err := models.DB.GetImpactedProjects(repoFullName, commitSha)
	// TODO: is this check for db impacted projects necessary?
	if len(dbImpactedProjects) == 0 {
		for _, impactedProject := range impactedProjects {
			_, err = models.DB.CreateImpactedProject(repoFullName, commitSha, impactedProject.Name, &branch, &prNumber)
			if err != nil {
				commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error failed to update internal record of impacted projects %v", err))
				return err
			}
		}
	}

	// if flag set we dont allow more projects impacted than the number of changed files in PR (safety check)
	if config2.LimitByNumOfFilesChanged() {
		if len(impactedProjects) > len(changedFiles) {
			slog.Error("Number of impacted projects exceeds number of changed files",
				"prNumber", prNumber,
				"impactedProjectCount", len(impactedProjects),
				"changedFileCount", len(changedFiles),
			)

			commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error the number impacted projects %v exceeds number of changed files: %v", len(impactedProjects), len(changedFiles)))

			slog.Debug("Detailed event information",
				slog.Group("details",
					slog.Any("changedFiles", changedFiles),
					slog.Int("configLength", len(diggerYmlStr)),
					slog.Int("impactedProjectCount", len(impactedProjects)),
				),
			)

			return fmt.Errorf("error processing event")
		}
	}

	maxImpactedProjectsPerChange := config2.MaxImpactedProjectsPerChange()
	hasForceLabel := slices.Contains(prLabelsStr, "digger:force")
	if len(impactedProjects) > maxImpactedProjectsPerChange && !hasForceLabel {
		slog.Error("Number of impacted projects exceeds number of changed files",
			"prNumber", prNumber,
			"impactedProjectCount", len(impactedProjects),
			"changedFileCount", len(changedFiles),
		)

		commentReporterManager.UpdateComment(fmt.Sprintf(":x: Error the number impacted projects %v exceeds Max allowed ImpactedProjectsPerChange: %v, we set this limit to protect against hitting github API limits. Add the 'digger:force' label to bypass this limit.", len(impactedProjects), maxImpactedProjectsPerChange))

		slog.Debug("Detailed event information",
			slog.Group("details",
				slog.Any("changedFiles", changedFiles),
				slog.Int("configLength", len(diggerYmlStr)),
				slog.Int("impactedProjectCount", len(impactedProjects)),
			),
		)
		return fmt.Errorf("error processing event")
	}

	if hasForceLabel && len(impactedProjects) > maxImpactedProjectsPerChange {
		slog.Warn("Bypassing impacted projects limit due to digger:force label",
			"prNumber", prNumber,
			"impactedProjectCount", len(impactedProjects),
			"maxAllowed", maxImpactedProjectsPerChange,
		)
	}

	diggerCommand, err := scheduler.GetCommandFromJob(jobsForImpactedProjects[0])
	if err != nil {
		slog.Error("Could not determine Digger command from job",
			"prNumber", prNumber,
			"commands", jobsForImpactedProjects[0].Commands,
			"error", err,
		)
		segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: could not determine digger command from job: %v", err))
		return fmt.Errorf("unknown digger command in comment %v", err)
	}

	if *diggerCommand == scheduler.DiggerCommandNoop {
		slog.Info("Job is of type noop, no actions to perform",
			"prNumber", prNumber,
			"command", *diggerCommand,
		)
		return nil
	}

	if skipForDraftState(config.AllowDraftPRs, isDraft, action, *diggerCommand) {
		slog.Info("Skipping PR for its draft state",
			"prNumber", prNumber,
			"action", action,
			"isDraft", isDraft,
		)
		if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
			// This one is for aggregate reporting
			msg := ":construction_worker: Ignoring event as it is a draft and draft PRs are configured to be ignored"
			if !isDraft {
				msg = ":construction_worker: Ignoring event as the PR is ready for review again"
			}
			commentReporterManager.UpdateComment(msg)
		}
		return nil
	}

	if ready != nil {
		if *diggerCommand != scheduler.DiggerCommandPlan {
			return errors.New("Ready outcome writer expected a plan")
		}
		if err := saveReadyPlanScope(ready, *configSha, diggerYmlStr, impactedProjects); err != nil {
			return fmt.Errorf("record Ready plan scope: %w", err)
		}
	}

	if *diggerCommand == scheduler.DiggerCommandUnlock {
		if action == "closed" {
			// Reached when the close commands needed this checkout to be read, or
			// mix `digger unlock` with other commands.
			count, err := finishOrRetryPRUnlock(ctx, workDB, ghService, scope, repoID, live, 0)
			return reportPRClose(&commentReporterManager, count, err)
		}
		// Another push may change the head while the PR remains a draft.
		current, err := readPRWorkState(ctx, ghService, repoFullName, repoID, prNumber)
		if err != nil || current.GetState() != "open" || !current.GetDraft() {
			return nil
		}
		count, err := releaseOpenPRLocks(ctx, workDB, ghService, scope, repoID, current)
		return reportPRUnlock(&commentReporterManager, count, err)
	}

	// perform locking/unlocking in backend
	if err := locking2.PerformPRLockingActionOn(workDB, config, organisationId, githubExplicitLockRelease{ghService}, repoFullName, prNumber,
		impactedProjects, *diggerCommand, readyLockAdmission(ghService.Client, repoOwner, repoName, ready)); err != nil {
		if errors.Is(err, errReadyOccurrenceChanged) {
			return err
		}
		var conflict locking.ProjectLockConflict
		if ready != nil && errors.As(err, &conflict) && conflict.Namespace == repoFullName {
			if recordErr := models.DB.RecordReadyPlanRejection(context.Background(), ready, conflict.Project, conflict.Holder); recordErr != nil {
				return fmt.Errorf("record Ready plan lock rejection: %w", recordErr)
			}
			slog.Info("Ready plan rejected before dispatch", "readyEventId", ready.ReadyEventID,
				"prNumber", prNumber, "project", conflict.Project, "lockHolderPR", conflict.Holder)
		}
		slog.Error("Failed to perform lock action",
			"prNumber", prNumber,
			"command", *diggerCommand,
			"error", err,
		)
		commentReporterManager.UpdateComment(locking2.LockFailureComment(err))
		return fmt.Errorf("failed to perform lock action: %v", err)
	}

	if *diggerCommand == scheduler.DiggerCommandLock {
		commentReporterManager.UpdateComment(fmt.Sprintf(":white_check_mark: Command %v completed successfully", *diggerCommand))
		return nil
	}

	releaseCommandLock := func() {}
	defer func() { releaseCommandLock() }()
	if *diggerCommand == scheduler.DiggerCommandPlan {
		// Plan a commit once when two events, e.g. a push and ready_for_review, find it.
		var msg string
		var duplicate bool
		msg, duplicate, releaseCommandLock = guardDuplicateCommand(*diggerCommand, false, repoFullName, prNumber, commitSha, impactedProjects)
		if duplicate {
			slog.Info("Plan already running for this commit, skipping", "prNumber", prNumber, "commitSha", commitSha)
			if os.Getenv("DIGGER_REPORT_BEFORE_LOADING_CONFIG") == "1" {
				commentReporterManager.UpdateComment(msg)
			}
			return nil
		}
		if msg != "" {
			slog.Warn("Couldn't check for a running plan, planning anyway", "prNumber", prNumber, "reason", msg)
		}
	}

	// a pull request has led to jobs which would be triggered (ignoring closed event by here)
	segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request", map[string]string{})

	commentReporter, err := commentReporterManager.UpdateComment(":construction_worker: Digger starting... Config loaded successfully")
	if err != nil {
		slog.Error("Error initializing comment reporter",
			"prNumber", prNumber,
			"error", err,
		)
		segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
		return fmt.Errorf("error initializing comment reporter")
	}

	//err = utils.SetPRCommitStatusForJobs(ghService, prNumber, jobsForImpactedProjects)
	batchCheckRunData, jobsCheckRunIdsMap, err := utils.SetPRCheckForJobs(ghService, prNumber, jobsForImpactedProjects, commitSha, repoName, repoOwner)
	if err != nil {
		slog.Error("Error setting status for PR",
			"prNumber", prNumber,
			"error", err,
		)
		segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: error setting status for PR: %v", err))
		return fmt.Errorf("error setting status for PR: %v", err)
	}

	nLayers, _ := scheduler.CountUniqueLayers(jobsForImpactedProjects)
	slog.Debug("Number of layers",
		"prNumber", prNumber,
		"nLayers", nLayers,
		"respectLayers", config.RespectLayers,
	)
	if config.RespectLayers && nLayers > 1 {
		slog.Debug("Respecting layers",
			"prNumber", prNumber)
		err = utils.ReportLayersTableForJobs(commentReporter, jobsForImpactedProjects)
		if err != nil {
			slog.Error("Failed to comment initial status for jobs",
				"prNumber", prNumber,
				"jobCount", len(jobsForImpactedProjects),
				"error", err,
			)
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: Failed to comment initial status for jobs: %v", err))
			return fmt.Errorf("failed to comment initial status for jobs")
		}
		slog.Debug("not performing plan since there are multiple layers and respect_layers is enabled")
		return nil
	} else {
		err = utils.ReportInitialJobsStatus(commentReporter, jobsForImpactedProjects)
		if err != nil {
			slog.Error("Failed to comment initial status for jobs",
				"prNumber", prNumber,
				"jobCount", len(jobsForImpactedProjects),
				"error", err,
			)
			commentReporterManager.UpdateComment(fmt.Sprintf(":x: Failed to comment initial status for jobs: %v", err))
			return fmt.Errorf("failed to comment initial status for jobs")
		}
	}

	slog.Debug("Preparing job and project maps",
		"prNumber", prNumber,
		"projectCount", len(impactedProjects),
		"jobCount", len(jobsForImpactedProjects),
	)

	impactedProjectsMap := make(map[string]digger_config.Project)
	for _, p := range impactedProjects {
		impactedProjectsMap[p.Name] = p
	}

	impactedJobsMap := make(map[string]scheduler.Job)
	for _, j := range jobsForImpactedProjects {
		impactedJobsMap[j.ProjectName] = j
	}

	commentId, err := strconv.ParseInt(commentReporter.CommentId, 10, 64)
	if err != nil {
		slog.Error("Error parsing comment ID",
			"commentId", commentReporter.CommentId,
			"error", err,
		)
		segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: could not handle commentId: %v", err))
	}

	var aiSummaryCommentId = ""
	if config.Reporting.AiSummary {
		slog.Info("Creating AI summary comment", "prNumber", prNumber)
		aiSummaryComment, err := ghService.PublishComment(prNumber, "AI Summary will be posted here after completion")
		if err != nil {
			slog.Error("Could not post AI summary comment",
				"prNumber", prNumber,
				"error", err,
			)
			segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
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
		"prNumber", prNumber,
		"command", *diggerCommand,
		"jobCount", len(impactedJobsMap),
	)

	if config.RespectLayers {

	}

	// Compute teams, approvals, and approval_teams for policy evaluation
	jobsSlice := make([]scheduler.Job, 0, len(impactedJobsMap))
	for _, job := range impactedJobsMap {
		jobsSlice = append(jobsSlice, job)
	}
	err = populatePolicyFieldsForJobs(ghService, ghService, jobsSlice, repoOwner, prNumber)
	if err != nil {
		slog.Error("Error populating policy fields for jobs",
			"prNumber", prNumber,
			"error", err,
		)
		// Don't fail the entire process, just log the error
		// The CLI will use empty values if these aren't populated
	}
	// Update the map with populated jobs
	for i, job := range jobsSlice {
		impactedJobsMap[job.ProjectName] = jobsSlice[i]
	}

	batchId, _, err := utils.ConvertJobsToDiggerJobsOn(workDB, *diggerCommand, reporterType, models.DiggerVCSGithub, organisationId, impactedJobsMap, impactedProjectsMap, projectsGraph, installationId, branch, prNumber, repoOwner, repoName, repoFullName, commitSha, &commentId, diggerYmlStr, 0, aiSummaryCommentId, config.ReportTerraformOutputs, coverAllImpactedProjects, nil, batchCheckRunData, jobsCheckRunIdsMap, nil, ready)
	if err != nil {
		slog.Error("Error converting jobs to Digger jobs",
			"prNumber", prNumber,
			"error", err,
		)
		segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: ConvertJobsToDiggerJobs error: %v", err))
		return fmt.Errorf("error converting jobs")
	}
	if ready != nil {
		if batchId == nil {
			return errors.New("Ready plan batch identity missing")
		}
		if err := workDB.FinishReadyPlanBatch(context.Background(), ready, *batchId); err != nil {
			return fmt.Errorf("finish Ready plan batch: %w", err)
		}
	}

	releasePRWork()
	releaseCommandLock()

	slog.Info("Successfully created batch for jobs",
		"prNumber", prNumber,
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

	if config.CommentRenderMode == digger_config.CommentRenderModeGroupByModule {
		slog.Info("Using GroupByModule render mode for comments", "prNumber", prNumber)

		sourceDetails, err := reporting.PostInitialSourceComments(ghService, prNumber, impactedProjectsSourceMapping)
		if err != nil {
			slog.Error("Error posting initial source comments",
				"prNumber", prNumber,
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

	segment.Track(*org, repoOwner, vcsActorId, "github", "backend_trigger_job", map[string]string{})

	slog.Info("Getting CI backend",
		"prNumber", prNumber,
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
			"prNumber", prNumber,
			"repoFullName", repoFullName,
			"error", err,
		)
		segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: GetCiBackend error: %v", err))
		return fmt.Errorf("error fetching ci backed %v", err)
	}

	if ready != nil {
		if err := readyLockAdmission(ghService.Client, repoOwner, repoName, ready)(context.Background()); err != nil {
			slog.Info("Skipping workflow dispatch for changed Ready occurrence", "readyEventId", ready.ReadyEventID,
				"prNumber", prNumber, "batchId", batchId, "error", err)
			return nil
		}
	}

	slog.Info("Triggering Digger jobs",
		"prNumber", prNumber,
		"batchId", batchId,
		"repoFullName", repoFullName,
	)

	err = TriggerDiggerJobs(ciBackend, repoFullName, repoOwner, repoName, batchId, prNumber, ghService, gh)
	if err != nil {
		slog.Error("Error triggering Digger jobs",
			"prNumber", prNumber,
			"batchId", batchId,
			"error", err,
		)
		segment.Track(*org, repoOwner, vcsActorId, "github", "pull_request_ERROR", map[string]string{"error": err.Error()})
		commentReporterManager.UpdateComment(fmt.Sprintf(":x: TriggerDiggerJobs error: %v", err))
		return fmt.Errorf("error triggering Digger Jobs")
	}

	slog.Info("Successfully processed pull request event",
		"prNumber", prNumber,
		"batchId", batchId,
		"repoFullName", repoFullName,
	)

	return nil
}
