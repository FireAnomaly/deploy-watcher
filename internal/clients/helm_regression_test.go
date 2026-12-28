package clients

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestOCITagsPaginationDoesNotSucceedWithIncompleteCatalog(t *testing.T) {
	for _, pages := range []int{1, 5, 6} {
		t.Run(strconv.Itoa(pages), func(t *testing.T) {
			requests := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				page := 1
				if p := r.URL.Query().Get("page"); p != "" {
					var err error
					page, err = strconv.Atoi(p)
					if err != nil {
						t.Errorf("invalid page: %v", err)
					}
				}
				if page < pages {
					w.Header().Set("Link", fmt.Sprintf(`</v2/charts/service/tags/list?page=%d>; rel="next"`, page+1))
				}
				_, _ = fmt.Fprintf(w, `{"tags":["1.0.%d"]}`, page)
			}))
			defer srv.Close()
			tags, err := NewHelmClient(time.Second).ListOCITags(context.Background(), srv.URL+"/charts", "service", "", "")
			if pages > 5 {
				if err == nil || !strings.Contains(err.Error(), "incomplete") || len(tags) != 0 {
					t.Fatalf("incomplete catalog returned as usable: tags=%v err=%v", tags, err)
				}
				if requests != 5 {
					t.Fatalf("requests = %d, want limit 5", requests)
				}
			} else if err != nil || len(tags) != pages || requests != pages {
				t.Fatalf("tags=%v requests=%d err=%v, want %d complete pages", tags, requests, err, pages)
			}
		})
	}
}

func TestGitOpsScanPreservesClusterAndChartSourceNamespace(t *testing.T) {
	dir := t.TempDir()
	clusterDir := filepath.Join(dir, "production")
	if err := os.Mkdir(clusterDir, 0o700); err != nil {
		t.Fatal(err)
	}
	manifest := `kind: HelmRepository
metadata:
  name: shared
  namespace: sources
spec:
  url: https://charts.invalid
---
kind: HelmRelease
metadata:
  name: cross-namespace
  namespace: apps
spec:
  chart:
    spec:
      chart: service
      version: 4.0.x
      sourceRef:
        name: shared
        namespace: sources
---
kind: HelmRelease
metadata:
  name: default-namespace
  namespace: apps
spec:
  chart:
    spec:
      chart: service
      sourceRef:
        name: local
`
	if err := os.WriteFile(filepath.Join(clusterDir, "helm.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	snap, err := ScanGitOpsRepo(dir, []string{"production", "dev"})
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repositories) != 1 || snap.Repositories[0].Cluster != "production" || snap.Repositories[0].Namespace != "sources" {
		t.Fatalf("repository scope lost: %+v", snap.Repositories)
	}
	if len(snap.Releases) != 2 {
		t.Fatalf("releases = %+v", snap.Releases)
	}
	for _, rel := range snap.Releases {
		want := "apps"
		if rel.Name == "cross-namespace" {
			want = "sources"
		}
		if rel.Cluster != "production" || rel.SourceNamespace != want {
			t.Errorf("release source scope lost: %+v, want namespace %q", rel, want)
		}
	}
}
