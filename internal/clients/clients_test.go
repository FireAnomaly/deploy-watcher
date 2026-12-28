package clients

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPrometheusClientViaGrafanaProxy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer glsa_secret" {
			t.Fatalf("missing bearer token, got %q", r.Header.Get("Authorization"))
		}
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom-uid/api/v1/query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","name":"auth-api"},"value":[1794419200,"1"]}]}}`))
		case "/api/datasources/proxy/uid/prom-uid/api/v1/query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"cluster":"production"},"values":[[1794419000,"0.5"],[1794419060,"12.5"]]}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	pc := NewPrometheusClient(srv.URL, "", "prom-uid", "glsa_secret", 5*time.Second)
	vec, err := pc.QueryInstant(context.Background(), "gotk_resource_info", time.Unix(1794419200, 0))
	if err != nil {
		t.Fatalf("QueryInstant: %v", err)
	}
	if len(vec) != 1 || vec[0].Metric["name"] != "auth-api" || vec[0].Value != 1 {
		t.Fatalf("unexpected vector: %+v", vec)
	}

	mat, err := pc.QueryRange(context.Background(), "rate(errors[5m])", time.Unix(1794419000, 0), time.Unix(1794419200, 0), time.Minute)
	if err != nil {
		t.Fatalf("QueryRange: %v", err)
	}
	if len(mat) != 1 || len(mat[0].Samples) != 2 || mat[0].Samples[1].Value != 12.5 {
		t.Fatalf("unexpected matrix: %+v", mat)
	}
	if u := pc.ExploreURL("up", time.Hour); u == "" {
		t.Fatal("expected ExploreURL")
	}
}

func TestLokiTempoPyroscopeClients(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/loki-uid/loki/api/v1/query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"source-controller"},"values":[["1794419148616545161","failed to login to registry"]]}]}}`))
		case "/api/datasources/proxy/uid/tempo/api/search":
			_, _ = w.Write([]byte(`{"traces":[{"traceID":"abc123","rootServiceName":"api-gateway","rootTraceName":"GET /deals","durationMs":1240,"serviceStats":{"api-gateway":{"spanCount":4,"errorCount":1}}}]}`))
		case "/api/datasources/proxy/uid/pyroscope/pyroscope/render":
			_, _ = w.Write([]byte(`{"flamebearer":{"names":["total","main.go","net/http.Read","db.Query"],"levels":[[0,100,0,0],[0,100,20,1],[0,80,80,3]],"numTicks":100}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	loki := NewLokiClient(srv.URL, "", "loki-uid", "tok", 5*time.Second)
	logs, err := loki.QueryLogs(ctx, `{namespace="flux-system"}`, time.Now().Add(-time.Hour), time.Now(), 10)
	if err != nil || len(logs) != 1 || logs[0].Labels["service_name"] != "source-controller" {
		t.Fatalf("Loki QueryLogs unexpected: err=%v logs=%+v", err, logs)
	}

	tempo := NewTempoClient(srv.URL, "", "tempo", "tok", 5*time.Second)
	traces, err := tempo.Search(ctx, `{ status = error }`, time.Now().Add(-time.Hour), time.Now(), 10)
	if err != nil || len(traces) != 1 || traces[0].ErrorCount != 1 {
		t.Fatalf("Tempo Search unexpected: err=%v traces=%+v", err, traces)
	}

	pyro := NewPyroscopeClient(srv.URL, "", "pyroscope", "tok", 5*time.Second)
	hots, err := pyro.QueryTopFunctions(ctx, `process_cpu:cpu:nanoseconds:cpu:nanoseconds{service_name="api-gateway"}`, time.Now().Add(-time.Hour), time.Now(), 5)
	if err != nil || len(hots) != 2 || hots[0].Function != "db.Query" || hots[0].SelfPct != 80 {
		t.Fatalf("Pyroscope QueryTopFunctions unexpected: err=%v hots=%+v", err, hots)
	}
}

func TestHelmIndexAndOCITagsAndGitOpsScan(t *testing.T) {
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/charts/index.yaml":
			_, _ = w.Write([]byte(`
apiVersion: v1
entries:
  alloy:
    - version: 1.13.1
    - version: 1.15.0
    - version: 2.0.0-rc.1
`))
		case "/token":
			_, _ = w.Write([]byte(`{"token":"oci_tok"}`))
		case "/v2/registry/service/tags/list":
			if r.Header.Get("Authorization") != "Bearer oci_tok" {
				w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="cr.example",scope="repository:registry/service:pull"`, srvURL))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"name":"registry/service","tags":["1.6.1","1.6.2","1.7.0","1.8.0-rc1"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	hc := NewHelmClient(5 * time.Second)
	cat, err := hc.FetchHelmRepoCatalog(context.Background(), srv.URL+"/charts")
	if err != nil {
		t.Fatalf("FetchHelmRepoCatalog: %v", err)
	}
	latest, ok := LatestChartVersion(cat, "alloy")
	if !ok || latest.Version != "1.15.0" {
		t.Fatalf("LatestChartVersion = %+v (ok=%v), want 1.15.0", latest, ok)
	}

	tags, err := hc.ListOCITags(context.Background(), srv.URL+"/registry", "service", "", "")
	if err != nil {
		t.Fatalf("ListOCITags: %v", err)
	}
	if len(tags) != 4 {
		t.Fatalf("tags = %v, want 4", tags)
	}

	// GitOps scanning test
	tmp := t.TempDir()
	prodDir := filepath.Join(tmp, "apps", "production")
	if err := os.MkdirAll(prodDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hrYAML := `
apiVersion: helm.toolkit.fluxcd.io/v2beta1
kind: HelmRelease
metadata:
  name: frontend-bff
  namespace: apps
spec:
  chart:
    spec:
      chart: service
      version: "1.6.2"
      sourceRef:
        kind: HelmRepository
        name: app-charts
  values:
    image:
      tag: "v1.11.2"
`
	if err := os.WriteFile(filepath.Join(prodDir, "frontend-bff.yaml"), []byte(hrYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(prodDir, "disabled-svc.yaml"), []byte(hrYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(prodDir, "kustomization.yaml"), []byte("resources:\n  - frontend-bff.yaml\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	snap, err := ScanGitOpsRepo(tmp, []string{"production", "dev"})
	if err != nil {
		t.Fatalf("ScanGitOpsRepo: %v", err)
	}
	if len(snap.Releases) != 1 || snap.Releases[0].Cluster != "production" || snap.Releases[0].Version != "1.6.2" {
		t.Fatalf("unexpected GitOps releases: %+v", snap.Releases)
	}
}
