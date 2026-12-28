package clients

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// gitOpsSyncMu serializes clone/fetch/reset for the shared managed checkout.
// Bot commands and the watch loop can run Helm scans concurrently.
var gitOpsSyncMu sync.Mutex

// SyncGitOpsRepo ensures repoDir contains the requested ref of repoURL and
// updates it before a scan. The directory is agent-managed: a fetch followed by
// a hard reset discards local edits, so callers must not point it at a
// developer's working copy. A failed sync is returned to the caller instead of
// silently comparing against stale manifests.
func SyncGitOpsRepo(ctx context.Context, repoURL, repoDir, ref string, timeout time.Duration) error {
	gitOpsSyncMu.Lock()
	defer gitOpsSyncMu.Unlock()
	return SyncGitOpsRepoLocked(ctx, repoURL, repoDir, ref, timeout)
}

// SyncGitOpsRepoLocked is like SyncGitOpsRepo, except the caller must already
// hold the mutex returned by LockGitOpsRepo.
func SyncGitOpsRepoLocked(ctx context.Context, repoURL, repoDir, ref string, timeout time.Duration) error {
	repoURL = strings.TrimSpace(repoURL)
	if repoURL == "" {
		return nil
	}
	repoDir = strings.TrimSpace(repoDir)
	if repoDir == "" {
		return fmt.Errorf("gitops repo dir is empty")
	}
	ref = strings.TrimSpace(ref)
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if _, err := os.Stat(filepath.Join(repoDir, ".git")); err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("inspect gitops checkout %s: %w", repoDir, err)
		}
		if err := os.MkdirAll(filepath.Dir(repoDir), 0o755); err != nil {
			return fmt.Errorf("create gitops cache dir: %w", err)
		}
		args := []string{"clone", "--quiet"}
		if ref != "" {
			args = append(args, "--branch", ref, "--single-branch")
		}
		args = append(args, "--", repoURL, repoDir)
		if _, err := runGit(runCtx, "", args...); err != nil {
			return fmt.Errorf("clone gitops repo %s: %w", repoURL, err)
		}
		return nil
	}

	if _, err := runGit(runCtx, "", "-C", repoDir, "remote", "set-url", "origin", repoURL); err != nil {
		return fmt.Errorf("set gitops remote: %w", err)
	}
	fetchArgs := []string{"-C", repoDir, "fetch", "--prune", "--quiet", "origin"}
	if ref != "" {
		fetchArgs = append(fetchArgs, ref)
	}
	if _, err := runGit(runCtx, "", fetchArgs...); err != nil {
		return fmt.Errorf("fetch gitops repo: %w", err)
	}
	if ref != "" {
		if _, err := runGit(runCtx, "", "-C", repoDir, "reset", "--hard", "--quiet", "FETCH_HEAD"); err != nil {
			return fmt.Errorf("reset gitops checkout to %s: %w", ref, err)
		}
		return nil
	}
	if _, err := runGit(runCtx, "", "-C", repoDir, "pull", "--ff-only", "--quiet"); err != nil {
		return fmt.Errorf("pull gitops checkout: %w", err)
	}
	return nil
}

// LockGitOpsRepo acquires the shared GitOps checkout mutex and returns an unlock function.
func LockGitOpsRepo() func() {
	gitOpsSyncMu.Lock()
	return gitOpsSyncMu.Unlock
}

// GitCommit describes a single commit in the GitOps repository.
type GitCommit struct {
	SHA          string
	ShortSHA     string
	Subject      string
	Body         string
	Author       string
	CommittedAt  time.Time
	ChangedFiles []string
}

// GitHeadSHA returns the current HEAD commit SHA of repoDir.
func GitHeadSHA(ctx context.Context, repoDir string, timeout time.Duration) (string, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := runGit(runCtx, "", "-C", repoDir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// GitCommitsBetween returns commits between oldSHA (exclusive) and newSHA (inclusive)
// in chronological order. If oldSHA is not an ancestor (e.g. force-push), only newSHA is returned.
func GitCommitsBetween(ctx context.Context, repoDir, oldSHA, newSHA string, timeout time.Duration) ([]GitCommit, error) {
	if strings.TrimSpace(newSHA) == "" || oldSHA == newSHA {
		return nil, nil
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	revRange := newSHA
	maxCount := []string{"-n", "1"}
	if strings.TrimSpace(oldSHA) != "" {
		if _, err := runGit(runCtx, "", "-C", repoDir, "merge-base", "--is-ancestor", oldSHA, newSHA); err == nil {
			revRange = oldSHA + ".." + newSHA
			maxCount = nil
		}
	}

	const recSep = "\x1e"
	const fieldSep = "\x1f"
	args := []string{"-C", repoDir, "log", "--reverse", "--format=" + recSep + "%H" + fieldSep + "%h" + fieldSep + "%s" + fieldSep + "%b" + fieldSep + "%an" + fieldSep + "%aI"}
	args = append(args, maxCount...)
	args = append(args, revRange)
	out, err := runGit(runCtx, "", args...)
	if err != nil {
		return nil, err
	}

	rawRecs := strings.Split(string(out), recSep)
	commits := make([]GitCommit, 0, len(rawRecs))
	for _, rec := range rawRecs {
		rec = strings.TrimSpace(rec)
		if rec == "" {
			continue
		}
		parts := strings.SplitN(rec, fieldSep, 6)
		if len(parts) < 6 {
			continue
		}
		ts, _ := time.Parse(time.RFC3339, strings.TrimSpace(parts[5]))
		c := GitCommit{
			SHA:         strings.TrimSpace(parts[0]),
			ShortSHA:    strings.TrimSpace(parts[1]),
			Subject:     strings.TrimSpace(parts[2]),
			Body:        strings.TrimSpace(parts[3]),
			Author:      strings.TrimSpace(parts[4]),
			CommittedAt: ts,
		}
		diffOut, diffErr := runGit(runCtx, "", "-C", repoDir, "diff-tree", "--no-commit-id", "--name-only", "-r", "--root", c.SHA)
		if diffErr == nil {
			for _, line := range strings.Split(string(diffOut), "\n") {
				line = strings.TrimSpace(line)
				if line != "" {
					c.ChangedFiles = append(c.ChangedFiles, line)
				}
			}
		}
		commits = append(commits, c)
	}
	return commits, nil
}

// GitIsAncestor reports whether ancestorSHA is an ancestor of (or equal to) descendantSHA in repoDir.
func GitIsAncestor(ctx context.Context, repoDir, ancestorSHA, descendantSHA string, timeout time.Duration) bool {
	ancestorSHA = strings.TrimSpace(ancestorSHA)
	descendantSHA = strings.TrimSpace(descendantSHA)
	if repoDir == "" || ancestorSHA == "" || descendantSHA == "" {
		return false
	}
	if ancestorSHA == descendantSHA {
		return true
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := runGit(runCtx, "", "-C", repoDir, "merge-base", "--is-ancestor", ancestorSHA, descendantSHA)
	return err == nil
}

// GitShowFile returns the contents of relPath at git revision rev.
// Returns (nil, false, nil) when the file does not exist in that revision.
func GitShowFile(ctx context.Context, repoDir, rev, relPath string, timeout time.Duration) ([]byte, bool, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := runGit(runCtx, "", "-C", repoDir, "show", rev+":"+relPath)
	if err != nil {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "does not exist") || strings.Contains(msg, "exists on disk, but not in") || strings.Contains(msg, "invalid object name") {
			return nil, false, nil
		}
		return nil, false, err
	}
	return out, true, nil
}

func runGit(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	if os.Getenv("GIT_SSH_COMMAND") == "" {
		cmd.Env = append(cmd.Env, "GIT_SSH_COMMAND=ssh -o BatchMode=yes")
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		if ctx.Err() != nil {
			return out, fmt.Errorf("git %s: %w", strings.Join(args, " "), ctx.Err())
		}
		return out, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, truncateSnippet(out, 500))
	}
	return out, nil
}
