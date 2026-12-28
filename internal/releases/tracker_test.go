package releases

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
)

func TestTrackerFirstRunSeedsHeadWithoutSpam(t *testing.T) {
	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "CI")
	runGit("config", "user.email", "ci@example.com")
	if err := os.MkdirAll(filepath.Join(dir, "apps/production"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "apps/production/app.yaml"), []byte("kind: HelmRelease\nmetadata:\n  name: app\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "init")

	cfg := config.Default()
	cfg.Helm.GitOpsRepoPath = dir
	cfg.Releases.Enabled = true
	cfg.Releases.Clusters = []string{"production", "dev"}
	cfg.Releases.StateFile = filepath.Join(t.TempDir(), "releases.json")

	tr := NewTracker(cfg, detect.Arsenal{})
	res, err := tr.Step(context.Background(), time.Now().UTC())
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	if res.Detected != 0 || res.Alerts != 0 {
		t.Fatalf("first run must only seed HEAD, got %+v", res)
	}
	st, err := tr.Status()
	if err != nil || st.LastSeenSHA == "" {
		t.Fatalf("expected LastSeenSHA to be seeded, got %+v err=%v", st, err)
	}
}

func TestKustomizationCoversCommitAcceptsNewerDescendant(t *testing.T) {
	dir := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
		return string(out)
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "CI")
	runGit("config", "user.email", "ci@example.com")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "prod deploy")
	prodSHA := strings.TrimSpace(runGit("rev-parse", "HEAD"))
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("commit", "-am", "dev deploy")
	devSHA := strings.TrimSpace(runGit("rev-parse", "HEAD"))

	ctx := context.Background()
	relProd := &TrackedRelease{CommitSHA: prodSHA, ShortSHA: prodSHA[:7]}
	relDev := &TrackedRelease{CommitSHA: devSHA, ShortSHA: devSHA[:7]}

	if !kustomizationCoversCommit(ctx, dir, "v1.35@sha1:"+devSHA, relProd) {
		t.Fatalf("expected newer descendant revision %s to cover ancestor %s", devSHA, prodSHA)
	}
	if kustomizationCoversCommit(ctx, dir, "v1.35@sha1:"+prodSHA, relDev) {
		t.Fatalf("older ancestor revision %s must not cover descendant %s", prodSHA, devSHA)
	}
}
