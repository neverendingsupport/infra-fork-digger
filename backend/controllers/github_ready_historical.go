package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/google/go-github/v61/github"
)

const readyHistoricalDrainEnv = "DIGGER_READY_HISTORICAL_DRAIN"

var readyDrainEvidenceSHA = regexp.MustCompile(`^[0-9a-f]{64}$`)

// InstallReadyHistoricalDrain installs the operator's independently verified
// writer drain before this process starts serving requests. The attestation
// persists across restarts, independently of prospective Ready capture.
func InstallReadyHistoricalDrain(ctx context.Context) error {
	value := os.Getenv(readyHistoricalDrainEnv)
	if value == "" {
		return nil
	}
	var drain models.ReadyHistoricalDrain
	decoder := json.NewDecoder(strings.NewReader(value))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&drain); err != nil {
		return errors.New("invalid historical Ready drain JSON")
	}
	var trailing any
	if !errors.Is(decoder.Decode(&trailing), io.EOF) {
		return errors.New("unexpected content after historical Ready drain")
	}
	owner, name, ok := strings.Cut(drain.FullName, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") || len(drain.FullName) > 256 ||
		drain.RepositoryID <= 0 || drain.AppID <= 0 || drain.InstallationID <= 0 ||
		!readyPlanSHA.MatchString(drain.WriterRevision) || !readyDrainEvidenceSHA.MatchString(drain.SHA256) ||
		drain.DrainedAt.IsZero() || drain.DrainedAt.Nanosecond() != 0 || !drain.DrainedAt.Before(time.Now()) {
		return errors.New("invalid historical Ready drain binding")
	}
	return models.DB.InstallReadyHistoricalDrain(ctx, drain)
}

// fenceHistoricalReadyDelivery leaves fresh deliveries on their existing path.
// A delayed pre-drain delivery must be classified before legacy reporting or
// locking, using the same closed/head condition as the authenticated read API.
func fenceHistoricalReadyDelivery(ctx context.Context, gh utils.GithubClientProvider, event *github.PullRequestEvent, appID int64) (bool, error) {
	repo, pr := event.GetRepo(), event.GetPullRequest()
	readyAt := pr.GetUpdatedAt().Time
	if readyAt.IsZero() || repo.GetID() <= 0 || pr.GetID() <= 0 || !readyPlanSHA.MatchString(pr.GetHead().GetSHA()) {
		return false, nil
	}
	installationID := event.GetInstallation().GetID()
	drain, err := models.DB.ReadReadyHistoricalDrain(ctx, repo.GetFullName(), appID, installationID)
	if err != nil || drain == nil || !readyAt.Before(drain.DrainedAt) {
		return false, err
	}
	if drain.RepositoryID != repo.GetID() || pr.GetBase().GetRepo().GetID() != repo.GetID() || event.GetSender().GetID() <= 0 {
		return false, errors.New("historical Ready delivery lacks the attested repository identity")
	}
	client, _, err := gh.Get(appID, installationID)
	if err != nil || client == nil {
		return false, errors.New("historical Ready delivery GitHub read is unavailable")
	}
	current, _, err := client.PullRequests.Get(ctx, repo.GetOwner().GetLogin(), repo.GetName(), pr.GetNumber())
	if err != nil {
		return false, fmt.Errorf("read delayed Ready pull request: %w", err)
	}
	if current.GetID() != pr.GetID() || current.GetNumber() != pr.GetNumber() || current.GetBase().GetRepo().GetID() != drain.RepositoryID ||
		(current.GetState() != "open" && current.GetState() != "closed") || !readyPlanSHA.MatchString(current.GetHead().GetSHA()) {
		return false, errors.New("delayed Ready pull request lacks authenticated state")
	}
	return closedHistoricalReady(current, pr.GetHead().GetSHA(), readyAt, drain.DrainedAt), nil
}

func closedHistoricalReady(pr *github.PullRequest, oldHead string, readyAt, drainedAt time.Time) bool {
	merged, closed := pr.GetMergedAt().Time, pr.GetClosedAt().Time
	return pr.GetState() == "closed" && pr.GetMerged() && readyPlanSHA.MatchString(pr.GetMergeCommitSHA()) &&
		readyPlanSHA.MatchString(pr.GetHead().GetSHA()) && pr.GetHead().GetSHA() != oldHead &&
		!readyAt.IsZero() && readyAt.Before(merged) && !closed.Before(merged) && closed.Before(drainedAt)
}
