package infra

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
)

func TestHelmUpstreamScopesSameNamedRepositories(t *testing.T) {
	for _, tc := range []struct {
		name      string
		clusters  []string
		gitSource bool
		override  bool
	}{
		{name: "metric-source-namespace"},
		{name: "gitops-source-namespace", gitSource: true},
		{name: "ignored-cluster", clusters: []string{"production"}},
		{name: "explicit-global-override", override: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := map[string]int{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests[r.URL.Path]++
				versions := map[string]string{"/prod-a/index.yaml": "1.1.0", "/prod-b/index.yaml": "1.2.0", "/dev-a/index.yaml": "1.3.0", "/override/index.yaml": "2.0.0"}
				version, ok := versions[r.URL.Path]
				if !ok {
					http.NotFound(w, r)
					return
				}
				_, _ = fmt.Fprintf(w, "entries:\n  service:\n    - version: %s\n", version)
			}))
			defer srv.Close()
			cfg := config.Default()
			cfg.Agent.Clusters = tc.clusters
			cfg.Helm.Repositories = nil
			cfg.Helm.PinnedCharts = nil
			if tc.override {
				cfg.Helm.Repositories = []config.HelmRepoConfig{{Name: "shared", URL: srv.URL + "/override"}}
			}
			var samples []clients.VectorSample
			var snap clients.GitOpsSnapshot
			for _, scope := range []struct{ cluster, namespace, path string }{{"production", "a", "prod-a"}, {"production", "b", "prod-b"}, {"dev", "a", "dev-a"}} {
				samples = append(samples, clients.VectorSample{Metric: map[string]string{"cluster": scope.cluster, "customresource_kind": "HelmRepository", "exported_namespace": scope.namespace, "name": "shared", "url": srv.URL + "/" + scope.path}})
				labels := map[string]string{"cluster": scope.cluster, "customresource_kind": "HelmRelease", "exported_namespace": "apps", "name": scope.path, "chart_name": "service", "chart_source_name": "shared", "chart_source_namespace": scope.namespace, "revision": "1.0.0"}
				if tc.gitSource {
					delete(labels, "chart_source_namespace")
					snap.Releases = append(snap.Releases, clients.GitOpsHelmRelease{Cluster: scope.cluster, Namespace: "apps", Name: scope.path, SourceName: "shared", SourceNamespace: scope.namespace})
				}
				samples = append(samples, clients.VectorSample{Metric: labels})
			}
			objects := parseFluxObjects(samples)
			enrichFluxSourceRefs(objects, snap)
			watcher := NewHelmWatcher(cfg, detect.Arsenal{Helm: clients.NewHelmClient(time.Second)})
			findings, errs := watcher.checkUpstreamFreshness(context.Background(), objects, snap, time.Now())
			wantCount := 3
			if len(tc.clusters) != 0 {
				wantCount = 2
			}
			if len(errs) != 0 || len(findings) != wantCount {
				t.Fatalf("findings=%+v errors=%+v, want %d findings", findings, errs, wantCount)
			}
			seenResources := map[string]bool{}
			for _, finding := range findings {
				identity := finding.Cluster + "/" + finding.Resource
				if seenResources[identity] {
					t.Errorf("source-specific findings share identity %s", identity)
				}
				seenResources[identity] = true
				details := finding.Evidence[0].Details
				path := "/prod-" + details["source_namespace"]
				if finding.Cluster == "dev" {
					path = "/dev-a"
				}
				if tc.override {
					path = "/override"
				}
				if details["repository"] != srv.URL+path {
					t.Errorf("wrong source for %s: %+v", identity, details)
				}
			}
			if len(tc.clusters) != 0 && requests["/dev-a/index.yaml"] != 0 {
				t.Fatalf("ignored cluster contacted: %v", requests)
			}
			if tc.override && (len(requests) != 1 || requests["/override/index.yaml"] != 1) {
				t.Fatalf("global override did not replace discovered catalogs: %v", requests)
			}
		})
	}
}

func TestHelmUpstreamRejectsAmbiguousSourceWithoutNamespace(t *testing.T) {
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		_, _ = w.Write([]byte("entries: {}"))
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Helm.Repositories = nil
	objects := []fluxObject{
		{Cluster: "production", Kind: "HelmRepository", Namespace: "a", Name: "shared", URL: srv.URL + "/a"},
		{Cluster: "production", Kind: "HelmRepository", Namespace: "b", Name: "shared", URL: srv.URL + "/b"},
		{Cluster: "production", Kind: "HelmRelease", Namespace: "apps", Name: "app", ChartName: "service", ChartSourceName: "shared", Revision: "1.0.0"},
	}
	watcher := NewHelmWatcher(cfg, detect.Arsenal{Helm: clients.NewHelmClient(time.Second)})
	findings, errs := watcher.checkUpstreamFreshness(context.Background(), objects, clients.GitOpsSnapshot{}, time.Now())
	if len(findings) != 0 || len(errs) != 1 || !strings.Contains(errs[0].Error, "ambiguous") || requests != 0 {
		t.Fatalf("ambiguous source was used: findings=%+v errors=%+v requests=%d", findings, errs, requests)
	}
	// A supplied namespace must not fall back to another namespace's source.
	objects[2].ChartSourceNamespace = "missing"
	_, errs = watcher.checkUpstreamFreshness(context.Background(), objects, clients.GitOpsSnapshot{}, time.Now())
	if len(errs) != 0 || requests != 0 {
		t.Fatalf("missing explicit source unexpectedly contacted another repository: errors=%+v requests=%d", errs, requests)
	}
}

func TestFluxCorrelationUsesScopedSourceAndAvoidsAmbiguity(t *testing.T) {
	cfg := config.Default()
	watcher := NewHelmWatcher(cfg, detect.Arsenal{Prometheus: clients.NewPrometheusClient("http://metrics.invalid", "", "prom", "", time.Second)})
	objects := []fluxObject{
		{Cluster: "production", Kind: "HelmRepository", Namespace: "a", Name: "shared", Ready: "False"},
		{Cluster: "production", Kind: "HelmRepository", Namespace: "b", Name: "shared", Ready: "True"},
		{Cluster: "dev", Kind: "HelmRepository", Namespace: "a", Name: "shared", Ready: "False"},
		{Cluster: "production", Kind: "HelmRelease", Namespace: "apps", Name: "failed-source", Ready: "False", ChartSourceName: "shared", ChartSourceNamespace: "a"},
		{Cluster: "production", Kind: "HelmRelease", Namespace: "apps", Name: "healthy-source", Ready: "False", ChartSourceName: "shared", ChartSourceNamespace: "b"},
		{Cluster: "production", Kind: "HelmRelease", Namespace: "apps", Name: "unknown-source", Ready: "False", ChartSourceName: "shared"},
	}
	findings := watcher.evaluateFluxStates(objects, nil, time.Now())
	for _, finding := range findings {
		switch finding.Service {
		case "shared":
			want := "flux-source:" + finding.Cluster + ":a:shared"
			if finding.RootCauseKey != want {
				t.Errorf("root key=%q, want %q", finding.RootCauseKey, want)
			}
		case "failed-source":
			if finding.AffectedByKey != "flux-source:production:a:shared" {
				t.Errorf("wrong affected key %q", finding.AffectedByKey)
			}
		case "healthy-source", "unknown-source":
			if finding.AffectedByKey != "" {
				t.Errorf("incorrectly correlated %s to %q", finding.Service, finding.AffectedByKey)
			}
		}
	}
}

func TestGitOpsDriftChecksVersionConstraintsSemantically(t *testing.T) {
	for _, tc := range []struct {
		constraint string
		version    string
		drift      bool
		invalid    bool
	}{
		{constraint: "4.0.x", version: "4.0.17"},
		{constraint: "~1.2", version: "1.2.5"},
		{constraint: ">=1.0 <2.0", version: "1.9.0"},
		{constraint: "1.2.3", version: "v1.2.3+build.1"},
		{constraint: "4.0.x", version: "4.1.0", drift: true},
		{constraint: "1.2.3", version: "1.2.4", drift: true},
		{constraint: "broken", version: "1.2.3", invalid: true},
	} {
		t.Run(tc.constraint+"/"+tc.version, func(t *testing.T) {
			watcher := NewHelmWatcher(config.Default(), detect.Arsenal{})
			live := []fluxObject{{Cluster: "production", Namespace: "apps", Name: "app", Kind: "HelmRelease", Revision: tc.version}}
			snap := clients.GitOpsSnapshot{Releases: []clients.GitOpsHelmRelease{{Cluster: "production", Namespace: "apps", Name: "app", Chart: "service", Version: tc.constraint}}}
			findings, errs := watcher.checkGitOpsDrift(live, snap, time.Now())
			if (len(errs) > 0) != tc.invalid || (len(findings) > 0) != tc.drift {
				t.Fatalf("findings=%+v errors=%+v; want drift=%v invalid=%v", findings, errs, tc.drift, tc.invalid)
			}
		})
	}
}
