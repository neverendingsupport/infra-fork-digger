package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"time"

	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/diggerhq/digger/libs/digger_config"
	"github.com/google/go-github/v61/github"
	"github.com/google/uuid"
)

const readyPlanCutoverEnv = "DIGGER_READY_OUTCOME_CUTOVER"
const readyTimelinePageLimit = 10

var readyPlanSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)
var errReadyOccurrenceChanged = errors.New("Ready occurrence changed before locking")

func configuredReadyPlanCutover() (time.Time, error) {
	value := os.Getenv(readyPlanCutoverEnv)
	if value == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339, value)
}

func readyPlanCutover(ctx context.Context, activate bool) (time.Time, error) {
	configured, err := configuredReadyPlanCutover()
	if err != nil {
		return time.Time{}, err
	}
	cutover, err := models.DB.ReadyPlanCutover(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if cutover.IsZero() && !configured.IsZero() && activate {
		cutover, err = models.DB.ActivateReadyPlanCutover(ctx, configured)
		if err != nil {
			return time.Time{}, err
		}
	}
	if cutover.IsZero() {
		return configured, nil
	}
	if !configured.IsZero() && !configured.Equal(cutover) {
		return time.Time{}, errors.New("configured Ready cutover disagrees with the installed boundary")
	}
	return cutover, nil
}

// receiveGitHubPullRequest applies the new protocol only to automatic Ready
// plans after the configured cutover. Existing deployments remain disabled.
func (d DiggerController) receiveGitHubPullRequest(ctx context.Context, event *github.PullRequestEvent, appID int64, delivery string) error {
	gh := d.GithubClientProvider
	if event.GetAction() != "ready_for_review" || os.Getenv("DIGGER_IGNORE_PULL_REQUEST_EVENTS") == "1" {
		return handlePullRequestEvent(gh, event, d.CiBackendProvider, appID)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	cutover, err := readyPlanCutover(ctx, true)
	if err != nil {
		return fmt.Errorf("invalid Ready plan cutover: %w", err)
	}
	fenced, err := fenceHistoricalReadyDelivery(ctx, gh, event, appID)
	if err != nil {
		return err
	}
	if fenced {
		slog.Info("Skipping verified historical Ready delivery", "prNumber", event.GetPullRequest().GetNumber(), "deliveryId", delivery)
		return nil
	}
	if cutover.IsZero() {
		return handlePullRequestEvent(gh, event, d.CiBackendProvider, appID)
	}
	attempt, err := newReadyPlanAttempt(event, appID, delivery)
	if err != nil {
		return err
	}
	if attempt.ReadyAt.Before(cutover) {
		slog.Info("Skipping historical Ready delivery", "prNumber", attempt.PRNumber, "deliveryId", attempt.DeliveryID)
		return nil
	}

	if err := resolveReadyPlanAttempt(ctx, gh, event, attempt); err != nil {
		return err
	}
	claimed, err := models.DB.ClaimReadyPlanAttempt(ctx, attempt)
	if err != nil {
		return fmt.Errorf("claim Ready event: %w", err)
	}
	if !claimed {
		slog.Info("Ready occurrence already claimed", "prNumber", attempt.PRNumber, "readyEventId", attempt.ReadyEventID)
		return nil
	}
	return handleReadyPullRequestEvent(gh, event, d.CiBackendProvider, appID, attempt)
}

func newReadyPlanAttempt(event *github.PullRequestEvent, appID int64, delivery string) (*models.ReadyPlanAttempt, error) {
	pr, repo := event.GetPullRequest(), event.GetRepo()
	id, err := uuid.Parse(delivery)
	if err != nil || id == uuid.Nil || delivery != id.String() || appID <= 0 ||
		pr.GetNumber() <= 0 || pr.GetID() <= 0 || pr.GetDraft() ||
		repo.GetID() <= 0 || pr.GetBase().GetRepo().GetID() != repo.GetID() ||
		event.GetInstallation().GetID() <= 0 || event.GetSender().GetID() <= 0 ||
		pr.GetUpdatedAt().IsZero() || pr.GetBase().GetRef() == "" ||
		!readyPlanSHA.MatchString(pr.GetHead().GetSHA()) || !readyPlanSHA.MatchString(pr.GetBase().GetSHA()) {
		return nil, errors.New("Ready delivery source is incomplete")
	}
	return &models.ReadyPlanAttempt{
		RepositoryID: repo.GetID(), RepoFullName: repo.GetFullName(),
		AppID: appID, InstallationID: event.GetInstallation().GetID(), DeliveryID: id,
		PRID: pr.GetID(), PRNumber: pr.GetNumber(), SenderID: event.GetSender().GetID(),
		ReadyAt: pr.GetUpdatedAt().Time.UTC(), HeadSHA: pr.GetHead().GetSHA(),
		BaseSHA: pr.GetBase().GetSHA(), BaseRef: pr.GetBase().GetRef(),
	}, nil
}

func resolveReadyPlanAttempt(ctx context.Context, gh utils.GithubClientProvider, event *github.PullRequestEvent, attempt *models.ReadyPlanAttempt) error {
	link, err := models.DB.GetGithubAppInstallationLink(attempt.InstallationID)
	if err != nil || link == nil || link.Status != models.GithubAppInstallationLinkActive {
		return errors.New("Ready installation has no active organisation")
	}
	repo, err := models.DB.GetRepoByFullName(link.OrganisationId, attempt.RepoFullName)
	if err != nil || repo == nil || repo.Organisation == nil || repo.GithubAppId != attempt.AppID ||
		repo.GithubAppInstallationId != attempt.InstallationID {
		return errors.New("Ready installation has no matching repository")
	}
	client, _, err := gh.Get(attempt.AppID, attempt.InstallationID)
	if err != nil || client == nil {
		return errors.New("Ready installation GitHub read is unavailable")
	}
	events, err := readReadyTimeline(ctx, client, event.GetRepo().GetOwner().GetLogin(), event.GetRepo().GetName(), attempt.PRNumber)
	if err != nil {
		return err
	}
	eventID, err := currentReadyEvent(events, attempt)
	if err != nil {
		return err
	}
	binding, err := models.DB.PlanContextBinding(ctx, repo.Organisation.ExternalId, repo.Organisation.ExternalSource, repo.ID)
	if err != nil || binding.FullName != attempt.RepoFullName || binding.AppID != attempt.AppID ||
		binding.InstallationID != attempt.InstallationID || binding.OrganisationID != link.OrganisationId {
		return errors.New("Ready repository or installation binding changed")
	}
	attempt.ReadyEventID, attempt.RepoID, attempt.OrganisationID = eventID, binding.RepoID, binding.OrganisationID
	return nil
}

func readReadyTimeline(ctx context.Context, client *github.Client, owner, repo string, number int) ([]*github.Timeline, error) {
	options := &github.ListOptions{Page: 1, PerPage: 100}
	var ready []*github.Timeline
	for i := 0; i < readyTimelinePageLimit; i++ {
		events, response, err := client.Issues.ListIssueTimeline(ctx, owner, repo, number, options)
		if err != nil {
			return nil, fmt.Errorf("read Ready timeline: %w", err)
		}
		for _, event := range events {
			if event.GetEvent() == "ready_for_review" || event.GetEvent() == "convert_to_draft" ||
				event.GetEvent() == "converted_to_draft" {
				ready = append(ready, event)
			}
		}
		if response.NextPage == 0 {
			return ready, nil
		}
		if response.NextPage != options.Page+1 {
			break
		}
		options.Page = response.NextPage
	}
	return nil, errors.New("Ready timeline exceeds the complete read limit")
}

func correlateReadyEvent(events []*github.Timeline, attempt *models.ReadyPlanAttempt) (int64, error) {
	var match int64
	for _, event := range events {
		if event.GetEvent() != "ready_for_review" || !event.GetCreatedAt().Time.Equal(attempt.ReadyAt) {
			continue
		}
		// A second Ready at the same instant cannot safely be assigned to this
		// delivery, even if GitHub omits its actor.
		if match != 0 || event.GetActor().GetID() != attempt.SenderID || event.GetID() <= 0 {
			return 0, errors.New("Ready occurrence is ambiguous")
		}
		match = event.GetID()
	}
	if match == 0 {
		return 0, errors.New("Ready occurrence has no verified timeline event")
	}
	return match, nil
}

func currentReadyEvent(events []*github.Timeline, attempt *models.ReadyPlanAttempt) (int64, error) {
	eventID, err := correlateReadyEvent(events, attempt)
	if err != nil {
		return 0, err
	}
	for _, event := range events {
		if event.GetEvent() == "ready_for_review" && event.GetID() == eventID {
			continue
		}
		at := event.GetCreatedAt().Time
		if at.IsZero() || !at.Before(attempt.ReadyAt) {
			return 0, errors.New("the Ready occurrence was superseded or its ordering is unknown")
		}
	}
	return eventID, nil
}

func confirmCurrentReadyEvent(ctx context.Context, client *github.Client, owner, name string, attempt *models.ReadyPlanAttempt) error {
	ctx, cancel := context.WithTimeout(ctx, planContextDeadline)
	defer cancel()
	events, err := readReadyTimeline(ctx, client, owner, name, attempt.PRNumber)
	if err != nil {
		return err
	}
	eventID, err := currentReadyEvent(events, attempt)
	if err != nil {
		return err
	}
	if eventID != attempt.ReadyEventID {
		return errors.New("the current Ready occurrence differs from the recorded claim")
	}
	return nil
}

func confirmReadyPlanSnapshot(ctx context.Context, client *github.Client, owner, name string, attempt *models.ReadyPlanAttempt) error {
	ctx, cancel := context.WithTimeout(ctx, planContextDeadline)
	defer cancel()
	pr, _, err := client.PullRequests.Get(ctx, owner, name, attempt.PRNumber)
	if err != nil {
		return fmt.Errorf("read current Ready pull request: %w", err)
	}
	if pr.GetID() != attempt.PRID || pr.GetNumber() != attempt.PRNumber ||
		pr.GetBase().GetRepo().GetID() != attempt.RepositoryID ||
		pr.GetState() != "open" || pr.GetDraft() || pr.GetHead().GetSHA() != attempt.HeadSHA ||
		pr.GetBase().GetSHA() != attempt.BaseSHA || pr.GetBase().GetRef() != attempt.BaseRef {
		return errors.New("Ready pull request no longer matches the original event")
	}
	return nil
}

func readyLockAdmission(client *github.Client, owner, name string, attempt *models.ReadyPlanAttempt) func(context.Context) error {
	if attempt == nil {
		return nil
	}
	return func(ctx context.Context) error {
		if err := confirmReadyPlanSnapshot(ctx, client, owner, name, attempt); err != nil {
			return fmt.Errorf("%w: %v", errReadyOccurrenceChanged, err)
		}
		if err := confirmCurrentReadyEvent(ctx, client, owner, name, attempt); err != nil {
			return fmt.Errorf("%w: %v", errReadyOccurrenceChanged, err)
		}
		return nil
	}
}

func saveReadyPlanScope(attempt *models.ReadyPlanAttempt, configSHA, config string, impacted []digger_config.Project) error {
	names := make([]string, 0, len(impacted))
	for _, project := range impacted {
		names = append(names, project.Name)
	}
	digest := sha256.Sum256([]byte(config))
	return models.DB.SetReadyPlanScope(context.Background(), attempt, configSHA, hex.EncodeToString(digest[:]), names)
}
