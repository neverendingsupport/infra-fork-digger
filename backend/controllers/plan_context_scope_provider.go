package controllers

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/go-github/v61/github"
)

const (
	planContextMaxFiles       = 3000 // GitHub's pull-request files endpoint ceiling.
	planContextMaxConfigBytes = 256 << 10
	planContextMaxPathBytes   = 4096
)

var errPlanContextResponseBudget = errors.New("GitHub response budget exceeded")

func scopeReadError(err error) error {
	if errors.Is(err, errPlanContextResponseBudget) {
		return scopeBudget()
	}
	return scopeUnavailable()
}

type planContextScopeError struct {
	Status int
	Reason string
}

func (e *planContextScopeError) Error() string { return e.Reason }

func scopeUnavailable() error {
	return &planContextScopeError{http.StatusServiceUnavailable, "scope_inputs_unavailable"}
}
func scopeBudget() error {
	return &planContextScopeError{http.StatusRequestEntityTooLarge, "scope_budget_exceeded"}
}
func scopeUnsupported(reason string) error {
	return &planContextScopeError{http.StatusUnprocessableEntity, reason}
}

// Read only commit-addressed Git objects. The Contents API can follow a symlink
// and present its target as a regular file.
func planContextConfig(ctx context.Context, client *github.Client, owner, repo, head string) (string, []byte, error) {
	commit, _, err := client.Git.GetCommit(ctx, owner, repo, head)
	if err != nil {
		return "", nil, scopeReadError(err)
	}
	if commit.GetSHA() != head || commit.GetTree().GetSHA() == "" {
		return "", nil, scopeUnavailable()
	}
	tree, _, err := client.Git.GetTree(ctx, owner, repo, commit.GetTree().GetSHA(), false)
	if err != nil {
		return "", nil, scopeReadError(err)
	}
	if tree.GetSHA() != commit.GetTree().GetSHA() || tree.Truncated == nil || tree.Entries == nil {
		return "", nil, scopeUnavailable()
	}
	if tree.GetTruncated() || len(tree.Entries) > 4096 {
		return "", nil, scopeBudget()
	}
	var config, attributes *github.TreeEntry
	for _, entry := range tree.Entries {
		if entry.GetPath() == "" {
			return "", nil, scopeUnavailable()
		}
		switch entry.GetPath() {
		case "digger.yml", "digger.yaml":
			if config != nil {
				return "", nil, scopeUnsupported("unsupported_configuration")
			}
			config = entry
		case ".gitattributes":
			if attributes != nil {
				return "", nil, scopeUnavailable()
			}
			attributes = entry
		}
	}
	if config == nil {
		return "", nil, scopeUnsupported("unsupported_configuration")
	}
	if attributes != nil {
		data, err := planContextBlob(ctx, client, owner, repo, attributes)
		if err != nil {
			return "", nil, err
		}
		// Linguist-only annotations leave checkout bytes unchanged. Other
		// attributes can invoke filters or change the config's encoding.
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 2 || strings.HasPrefix(fields[0], "[attr]") {
				return "", nil, scopeUnsupported("unsupported_checkout_attributes")
			}
			for _, attr := range fields[1:] {
				if !strings.HasPrefix(strings.TrimLeft(attr, "!-"), "linguist-") {
					return "", nil, scopeUnsupported("unsupported_checkout_attributes")
				}
			}
		}
	}
	data, err := planContextBlob(ctx, client, owner, repo, config)
	return head + ":" + config.GetPath() + "@" + config.GetSHA(), data, err
}

func planContextBlob(ctx context.Context, client *github.Client, owner, repo string, entry *github.TreeEntry) ([]byte, error) {
	if entry.GetType() != "blob" || (entry.GetMode() != "100644" && entry.GetMode() != "100755") {
		return nil, scopeUnsupported("unsupported_configuration")
	}
	if entry.Size == nil || entry.GetSize() < 0 || len(entry.GetSHA()) != 40 {
		return nil, scopeUnavailable()
	}
	if entry.GetSize() > planContextMaxConfigBytes {
		return nil, scopeBudget()
	}
	blob, _, err := client.Git.GetBlob(ctx, owner, repo, entry.GetSHA())
	if err != nil {
		return nil, scopeReadError(err)
	}
	if blob.GetEncoding() != "base64" || blob.Content == nil || blob.GetSHA() != entry.GetSHA() || blob.Size == nil || blob.GetSize() != entry.GetSize() {
		return nil, scopeUnavailable()
	}
	data, err := base64.StdEncoding.DecodeString(blob.GetContent())
	if err != nil || len(data) != entry.GetSize() {
		return nil, scopeUnavailable()
	}
	hash := sha1.New() // Git object ID, verified in addition to the SHA-256 config digest.
	fmt.Fprintf(hash, "blob %d%c", len(data), 0)
	hash.Write(data)
	if fmt.Sprintf("%x", hash.Sum(nil)) != entry.GetSHA() {
		return nil, scopeUnavailable()
	}
	return data, nil
}

// GitHub counts a rename as one file. Both names participate in Digger's
// matcher, including when only the previous name falls inside a project.
func planContextFiles(ctx context.Context, client *github.Client, owner, repo string, pr *github.PullRequest) ([]string, error) {
	if pr.ChangedFiles == nil || pr.GetChangedFiles() < 0 {
		return nil, scopeUnavailable()
	}
	if pr.GetChangedFiles() > planContextMaxFiles {
		return nil, scopeBudget()
	}
	seen := make(map[string]bool)
	paths := make([]string, 0, pr.GetChangedFiles())
	for page := 1; ; page++ {
		files, response, err := client.PullRequests.ListFiles(ctx, owner, repo, pr.GetNumber(), &github.ListOptions{PerPage: 100, Page: page})
		if err != nil {
			return nil, scopeReadError(err)
		}
		if response == nil || files == nil || len(files) > 100 || len(seen)+len(files) > pr.GetChangedFiles() {
			return nil, scopeUnavailable()
		}
		for _, file := range files {
			name := file.GetFilename()
			if name == "" || seen[name] || file.GetStatus() == "" || (file.GetStatus() == "renamed" && file.GetPreviousFilename() == "") || (file.PreviousFilename != nil && file.GetPreviousFilename() == "") {
				return nil, scopeUnavailable()
			}
			if len(name) > planContextMaxPathBytes || len(file.GetPreviousFilename()) > planContextMaxPathBytes {
				return nil, scopeBudget()
			}
			seen[name] = true
			paths = append(paths, name)
			if file.PreviousFilename != nil {
				paths = append(paths, file.GetPreviousFilename())
			}
		}
		if response.NextPage == 0 {
			if len(seen) != pr.GetChangedFiles() {
				return nil, scopeUnavailable()
			}
			return paths, nil
		}
		if response.NextPage != page+1 || len(files) != 100 || len(seen) >= pr.GetChangedFiles() {
			return nil, scopeUnavailable()
		}
	}
}
