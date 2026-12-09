package generic

import (
	"flag"
	"fmt"
	"github.com/google/shlex"
	"strconv"
	"strings"
)

type CommentParts struct {
	Projects    []string
	Layer       int
	Directories []string
	Force       bool
}

type multiFlag []string

func (m *multiFlag) String() string {
	return strings.Join(*m, ",")
}

func (m *multiFlag) Set(value string) error {
	*m = append(*m, value)
	return nil
}

// singleUseInt rejects multiple occurrences of the same flag.
type singleUseInt struct {
	val  int
	seen bool
	name string // for better error messages
}

func (s *singleUseInt) String() string { return strconv.Itoa(s.val) }
func (s *singleUseInt) Set(v string) error {
	if s.seen {
		return fmt.Errorf("--%s specified multiple times", s.name)
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return fmt.Errorf("invalid value for --%s: %w", s.name, err)
	}
	s.val = i
	s.seen = true
	return nil
}

// ParseDiggerCommentFlags parse the flags in the comment such as -p and -d and --layer
// validates that the right number of flags are specified
// Does not validate the "digger plan" part of the command that is left to a prior function
func ParseDiggerCommentFlags(comment string) (*CommentParts, bool, error) {
	return parseDiggerCommentFlags(comment, false)
}

// ParseDiggerUnlockFlags consumes the whole command. An invalid selector
// cannot turn an unlock into a request for every project.
func ParseDiggerUnlockFlags(comment string) (*CommentParts, error) {
	parts, _, err := parseDiggerCommentFlags(comment, true)
	return parts, err
}

func parseDiggerCommentFlags(comment string, unlock bool) (*CommentParts, bool, error) {
	comment = strings.TrimSpace(comment)

	args, err := shlex.Split(comment)
	if err != nil {
		return nil, false, fmt.Errorf("failed to split input %v", err)

	}

	if len(args) < 2 {
		return nil, false, fmt.Errorf("incorrect operation specified: (%v) err: %v", comment, err)
	}

	if unlock && (!strings.EqualFold(args[0], "digger") || !strings.EqualFold(args[1], "unlock")) {
		return nil, false, fmt.Errorf("expected digger unlock")
	}

	fs := flag.NewFlagSet("digger", flag.ContinueOnError)

	var projects multiFlag
	var directories multiFlag
	layer := &singleUseInt{val: -1, name: "layer"}

	fs.Var(&projects, "p", "project (short form)")
	fs.Var(&projects, "project", "project (long form)")

	fs.Var(&directories, "d", "directory (short form)")
	fs.Var(&directories, "directory", "directory (long form)")

	fs.Var(layer, "layer", "layer to plan or apply")

	force := fs.Bool("force", false, "run even if the same command is already running for this commit")

	err = fs.Parse(args[2:])
	if err != nil {
		return nil, false, fmt.Errorf("failed to parse input %v", comment)
	}

	if unlock {
		if len(fs.Args()) != 0 || (layer.seen && layer.val < 0) {
			return nil, false, fmt.Errorf("invalid unlock arguments")
		}
		for _, selector := range append(projects, directories...) {
			if strings.TrimSpace(selector) == "" {
				return nil, false, fmt.Errorf("empty unlock selector")
			}
		}
	}

	// ❗ Disallow mixing --layer with -p or -d
	if layer.val != -1 && (len(projects) > 0 || len(directories) > 0) {
		return nil, false, fmt.Errorf("cannot mix --layer with -p or -d")
	}

	return &CommentParts{
		Projects:    projects,
		Layer:       layer.val,
		Directories: directories,
		Force:       *force,
	}, true, nil
}
