package controllers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"

	"github.com/bradleyfalzon/ghinstallation/v2"
	"github.com/diggerhq/digger/backend/models"
	"github.com/diggerhq/digger/backend/utils"
	"github.com/google/go-github/v61/github"
)

// All requests are sequential and share one deadline and one byte budget,
// including the installation token exchange. Refuse oversized pages in full.
type planContextTransport struct {
	transport http.RoundTripper
	remaining int64
	count     int
}

func (t *planContextTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.count++
	if t.count > 64 || t.remaining <= 0 {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errPlanContextResponseBudget
	}
	response, err := t.transport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	limit := min(t.remaining, int64(4<<20))
	if response.ContentLength > limit {
		return nil, errPlanContextResponseBudget
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, errPlanContextResponseBudget
	}
	t.remaining -= int64(len(body))
	response.Body = io.NopCloser(bytes.NewReader(body))
	return response, nil
}

type planContextGitHub struct{ app, installation *github.Client }

type planContextKeyProvider interface {
	AppSigningKey(context.Context, int64) ([]byte, error)
}

func planContextClients(ctx context.Context, provider utils.GithubClientProvider, binding models.PlanContextBinding) (planContextGitHub, error) {
	keys, ok := provider.(planContextKeyProvider)
	if !ok {
		return planContextGitHub{}, scopeUnavailable()
	}
	key, err := keys.AppSigningKey(ctx, binding.AppID)
	if err != nil {
		return planContextGitHub{}, scopeUnavailable()
	}
	budget := &planContextTransport{transport: http.DefaultTransport, remaining: 24 << 20}
	atr, err := ghinstallation.NewAppsTransport(budget, binding.AppID, key)
	if err != nil {
		return planContextGitHub{}, scopeUnavailable()
	}
	stopRedirects := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	app, err := provider.NewClient(&http.Client{Transport: atr, CheckRedirect: stopRedirects})
	if err != nil {
		return planContextGitHub{}, scopeUnavailable()
	}
	atr.BaseURL = strings.TrimRight(app.BaseURL.String(), "/")
	itr := ghinstallation.NewFromAppsTransport(atr, binding.InstallationID)
	installation, err := provider.NewClient(&http.Client{Transport: itr, CheckRedirect: stopRedirects})
	if err != nil {
		return planContextGitHub{}, scopeUnavailable()
	}
	return planContextGitHub{app, installation}, nil
}

type planContextGeneration struct {
	GithubID, OwnerID, HeadRepoID                                      int64
	DefaultBranch, HeadSHA, HeadRef, BaseSHA, BaseRef, HeadRepo, State string
	ChangedFiles                                                       int
	Draft, Merged                                                      bool
	Labels                                                             []string
}

func (g planContextGitHub) read(ctx context.Context, b models.PlanContextBinding, q planContextRequest) (*github.Repository, *github.PullRequest, planContextGeneration, error) {
	var generation planContextGeneration
	owner, name, ok := strings.Cut(b.FullName, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return nil, nil, generation, contextError(http.StatusNotFound, "repository_binding_unavailable")
	}
	installation, _, err := g.app.Apps.FindRepositoryInstallation(ctx, owner, name)
	if err != nil {
		return nil, nil, generation, planContextProviderError(err)
	}
	if installation.GetAppID() != b.AppID || installation.GetID() != b.InstallationID || installation.SuspendedAt != nil || installation.GetAccount().GetID() <= 0 {
		return nil, nil, generation, contextError(http.StatusForbidden, "installation_mismatch")
	}
	repo, _, err := g.installation.Repositories.Get(ctx, owner, name)
	if err != nil {
		return nil, nil, generation, planContextProviderError(err)
	}
	if repo.GetID() <= 0 || repo.GetFullName() != b.FullName || repo.GetOwner().GetLogin()+"/"+repo.GetName() != b.FullName || repo.GetOwner().GetID() != installation.GetAccount().GetID() || repo.GetArchived() || repo.GetDisabled() || repo.GetDefaultBranch() == "" {
		return nil, nil, generation, contextError(http.StatusConflict, "repository_identity_changed")
	}
	pull, _, err := g.installation.PullRequests.Get(ctx, owner, name, q.pr)
	if err != nil {
		return nil, nil, generation, planContextProviderError(err)
	}
	base, head := pull.GetBase(), pull.GetHead()
	if pull.GetNumber() != q.pr || base.GetRepo().GetID() != repo.GetID() || base.GetRepo().GetFullName() != repo.GetFullName() || base.GetRef() != q.baseRef || base.GetSHA() != q.base || head.GetSHA() != q.head {
		return nil, nil, generation, contextError(http.StatusConflict, "generation_changed")
	}
	if head.GetRef() == "" || head.GetRepo().GetID() <= 0 || head.GetRepo().GetFullName() == "" || pull.State == nil || pull.Draft == nil || pull.Merged == nil || pull.ChangedFiles == nil || pull.GetChangedFiles() < 0 || pull.Labels == nil {
		return nil, nil, generation, scopeUnavailable()
	}
	labels := make([]string, 0, len(pull.Labels))
	for _, label := range pull.Labels {
		if label.GetName() == "" {
			return nil, nil, generation, scopeUnavailable()
		}
		labels = append(labels, label.GetName())
	}
	slices.Sort(labels)
	generation = planContextGeneration{
		GithubID: repo.GetID(), OwnerID: repo.GetOwner().GetID(), DefaultBranch: repo.GetDefaultBranch(),
		HeadRepoID: head.GetRepo().GetID(), HeadRepo: head.GetRepo().GetFullName(),
		HeadSHA: head.GetSHA(), HeadRef: head.GetRef(), BaseSHA: base.GetSHA(), BaseRef: base.GetRef(),
		State: pull.GetState(), ChangedFiles: pull.GetChangedFiles(), Draft: pull.GetDraft(),
		Merged: pull.GetMerged(), Labels: labels,
	}
	return repo, pull, generation, nil
}

func (g planContextGitHub) revalidate(ctx context.Context, b models.PlanContextBinding, q planContextRequest, original planContextGeneration) error {
	_, _, current, err := g.read(ctx, b, q)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, original) {
		return contextError(http.StatusConflict, "generation_changed")
	}
	return nil
}

func planContextProviderError(err error) error {
	if errors.Is(err, errPlanContextResponseBudget) {
		return contextError(http.StatusRequestEntityTooLarge, "scope_budget_exceeded")
	}
	var e *github.ErrorResponse
	if errors.As(err, &e) && e.Response != nil && e.Response.StatusCode == http.StatusNotFound {
		return contextError(http.StatusNotFound, "repository_or_pull_unavailable")
	}
	return scopeUnavailable()
}
