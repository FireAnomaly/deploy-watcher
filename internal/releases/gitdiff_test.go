package releases

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
)

func TestExtractCommitReleases(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	write := func(rel, content string) {
		t.Helper()
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	runGit("init", "-b", "main")
	runGit("config", "user.name", "CI")
	runGit("config", "user.email", "ci@example.com")

	write("apps/production/auth-api.yaml", `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: auth-api
  namespace: apps
spec:
  chart:
    spec:
      chart: service
      version: "1.6.2"
  values:
    image:
      tag: "v1.8.1"
`)
	runGit("add", ".")
	runGit("commit", "-m", "init")
	sha1, _ := clients.GitHeadSHA(ctx, dir, 5*time.Second)

	write("apps/production/auth-api.yaml", `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: auth-api
  namespace: apps
spec:
  chart:
    spec:
      chart: service
      version: "1.6.3"
  values:
    image:
      tag: "v1.8.2"
`)
	runGit("add", ".")
	runGit("commit", "-m", "deploy(production): auth-api v1.8.1 -> v1.8.2")
	sha2, _ := clients.GitHeadSHA(ctx, dir, 5*time.Second)

	commits, err := clients.GitCommitsBetween(ctx, dir, sha1, sha2, 5*time.Second)
	if err != nil || len(commits) != 1 {
		t.Fatalf("commits = %d err=%v", len(commits), err)
	}
	rels := ExtractCommitReleases(ctx, dir, commits[0], []string{"production", "dev"}, "default", 5*time.Second)
	if len(rels) != 1 {
		t.Fatalf("got %d releases, want 1", len(rels))
	}
	r := rels[0]
	if r.Cluster != "production" || len(r.Services) != 1 {
		t.Fatalf("unexpected release: %+v", r)
	}
	s := r.Services[0]
	if s.Name != "auth-api" || s.OldImageTag != "v1.8.1" || s.NewImageTag != "v1.8.2" || s.OldChartVersion != "1.6.2" || s.NewChartVersion != "1.6.3" {
		t.Fatalf("unexpected service diff: %+v", s)
	}

	// Verify default_apps_namespace fallback when metadata.namespace is omitted under apps/.
	write("apps/production/no-ns.yaml", `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: worker
spec:
  values:
    image:
      tag: "v1.0.0"
`)
	runGit("add", ".")
	runGit("commit", "-m", "add worker without namespace")
	sha3, _ := clients.GitHeadSHA(ctx, dir, 5*time.Second)
	c3, err := clients.GitCommitsBetween(ctx, dir, sha2, sha3, 5*time.Second)
	if err != nil || len(c3) != 1 {
		t.Fatalf("commits = %d err=%v", len(c3), err)
	}
	rels3 := ExtractCommitReleases(ctx, dir, c3[0], []string{"production"}, "custom-ns", 5*time.Second)
	if len(rels3) != 1 || len(rels3[0].Services) != 1 || rels3[0].Services[0].Namespace != "custom-ns" {
		t.Fatalf("expected custom-ns fallback, got %+v", rels3)
	}
}
