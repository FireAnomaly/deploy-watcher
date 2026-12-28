package clients

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestSyncGitOpsRepoClonesAndPulls(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	runTestGit(t, "", "init", "--bare", remote)
	seed := filepath.Join(root, "seed")
	runTestGit(t, "", "init", "-b", "main", seed)
	runTestGit(t, seed, "config", "user.email", "test@example.org")
	runTestGit(t, seed, "config", "user.name", "test")
	writeFile(t, filepath.Join(seed, "app.yaml"), "tag: v1\n")
	runTestGit(t, seed, "add", "app.yaml")
	runTestGit(t, seed, "commit", "-m", "v1")
	runTestGit(t, seed, "remote", "add", "origin", remote)
	runTestGit(t, seed, "push", "-u", "origin", "main")

	cache := filepath.Join(root, "cache", "gitops")
	if err := SyncGitOpsRepo(context.Background(), remote, cache, "main", 30*time.Second); err != nil {
		t.Fatalf("clone: %v", err)
	}
	if got := readFile(t, filepath.Join(cache, "app.yaml")); got != "tag: v1\n" {
		t.Fatalf("cloned content = %q", got)
	}

	writeFile(t, filepath.Join(seed, "app.yaml"), "tag: v2\n")
	runTestGit(t, seed, "commit", "-am", "v2")
	runTestGit(t, seed, "push")
	if err := SyncGitOpsRepo(context.Background(), remote, cache, "main", 30*time.Second); err != nil {
		t.Fatalf("pull: %v", err)
	}
	if got := readFile(t, filepath.Join(cache, "app.yaml")); got != "tag: v2\n" {
		t.Fatalf("pulled content = %q", got)
	}
}

func TestSyncGitOpsRepoNoURLIsNoop(t *testing.T) {
	if err := SyncGitOpsRepo(context.Background(), "", "/does/not/exist", "", time.Second); err != nil {
		t.Fatalf("empty URL must be a no-op: %v", err)
	}
}

func TestSyncGitOpsRepoLockedUnderLock(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	runTestGit(t, "", "init", "--bare", remote)
	seed := filepath.Join(root, "seed")
	runTestGit(t, "", "init", "-b", "main", seed)
	runTestGit(t, seed, "config", "user.email", "test@example.org")
	runTestGit(t, seed, "config", "user.name", "test")
	writeFile(t, filepath.Join(seed, "app.yaml"), "tag: v1\n")
	runTestGit(t, seed, "add", "app.yaml")
	runTestGit(t, seed, "commit", "-m", "v1")
	runTestGit(t, seed, "remote", "add", "origin", remote)
	runTestGit(t, seed, "push", "-u", "origin", "main")

	cache := filepath.Join(root, "cache", "gitops")
	unlock := LockGitOpsRepo()
	defer unlock()
	if err := SyncGitOpsRepoLocked(context.Background(), remote, cache, "main", 30*time.Second); err != nil {
		t.Fatalf("locked clone: %v", err)
	}
}

func runTestGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestGitCommitInspectionHelpers(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mustRunGit := func(t *testing.T, repoDir string, args ...string) {
		t.Helper()
		if _, err := runGit(ctx, "", append([]string{"-C", repoDir}, args...)...); err != nil {
			t.Fatal(err)
		}
	}
	mustRunGit(t, dir, "init", "-b", "main")
	mustRunGit(t, dir, "config", "user.name", "Test")
	mustRunGit(t, dir, "config", "user.email", "test@example.com")

	if err := os.MkdirAll(filepath.Join(dir, "apps/production"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "apps/production/auth.yaml"), "v1")
	mustRunGit(t, dir, "add", ".")
	mustRunGit(t, dir, "commit", "-m", "init auth")
	sha1, err := GitHeadSHA(ctx, dir, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	writeFile(t, filepath.Join(dir, "apps/production/auth.yaml"), "v2")
	mustRunGit(t, dir, "add", ".")
	mustRunGit(t, dir, "commit", "-m", "deploy(production): auth v1 -> v2")
	sha2, err := GitHeadSHA(ctx, dir, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	commits, err := GitCommitsBetween(ctx, dir, sha1, sha2, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(commits) != 1 {
		t.Fatalf("got %d commits, want 1", len(commits))
	}
	if commits[0].SHA != sha2 || len(commits[0].ChangedFiles) != 1 || commits[0].ChangedFiles[0] != "apps/production/auth.yaml" {
		t.Fatalf("unexpected commit: %+v", commits[0])
	}

	raw, exists, err := GitShowFile(ctx, dir, sha1, "apps/production/auth.yaml", 5*time.Second)
	if err != nil || !exists || string(raw) != "v1" {
		t.Fatalf("GitShowFile sha1 = %q exists=%v err=%v", string(raw), exists, err)
	}
	_, exists, err = GitShowFile(ctx, dir, sha1, "apps/production/missing.yaml", 5*time.Second)
	if err != nil || exists {
		t.Fatalf("GitShowFile missing = exists=%v err=%v", exists, err)
	}
}
