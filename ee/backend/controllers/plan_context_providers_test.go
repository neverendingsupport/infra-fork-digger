package controllers

import (
	"context"
	"encoding/base64"
	"net/http"
	"testing"

	"github.com/diggerhq/digger/backend/utils"
	ee "github.com/diggerhq/digger/ee/backend/providers/github"
	"github.com/stretchr/testify/require"
)

func TestPlanContextGitHubProviders(t *testing.T) {
	const signingKey = "fixture signing key"
	t.Setenv("GITHUB_APP_PRIVATE_KEY_BASE64", base64.StdEncoding.EncodeToString([]byte(signingKey)))
	t.Setenv("DIGGER_GITHUB_HOSTNAME", "github.example.test")
	type credentialProvider interface {
		utils.GithubClientProvider
		AppSigningKey(context.Context, int64) ([]byte, error)
	}
	for _, tc := range []struct {
		name     string
		provider credentialProvider
		baseURL  string
	}{
		{"community", utils.DiggerGithubRealClientProvider{}, "https://api.github.com/"},
		{"enterprise", ee.DiggerGithubEEClientProvider{}, "https://github.example.test/api/v3/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := tc.provider.AppSigningKey(t.Context(), 9)
			require.NoError(t, err)
			require.Equal(t, []byte(signingKey), key)
			transport := &http.Transport{}
			client, err := tc.provider.NewClient(&http.Client{Transport: transport})
			require.NoError(t, err)
			require.Same(t, transport, client.Client().Transport)
			require.Equal(t, tc.baseURL, client.BaseURL.String())

			t.Setenv("GITHUB_APP_PRIVATE_KEY_BASE64", "invalid%encoding")
			_, err = tc.provider.AppSigningKey(t.Context(), 9)
			require.Error(t, err)
		})
	}
}
