package infra

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/correlator"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestHelmWatcherRealClusterScenario(t *testing.T) {
	var ociURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			q := r.URL.Query().Get("query")
			switch q {
			case "gotk_resource_info":
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[
					{"metric":{"cluster":"production","customresource_kind":"HelmRepository","exported_namespace":"apps","name":"app-charts","ready":"False","url":"oci://registry.example.com/registry"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRelease","exported_namespace":"apps","name":"auth-api","chart_name":"service","chart_source_name":"app-charts","ready":"False"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"Kustomization","exported_namespace":"flux-system","name":"kafka-topics","ready":"Unknown"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRepository","exported_namespace":"flux-system","name":"grafana","ready":"True","url":"` + ociURL + `/helm-grafana"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRepository","exported_namespace":"flux-system","name":"prometheus-community","ready":"True","url":"` + ociURL + `/helm-prom"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRelease","exported_namespace":"monitoring","name":"alloy","chart_name":"alloy","chart_source_name":"grafana","ready":"True","revision":"1.13.1"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRelease","exported_namespace":"monitoring","name":"kube-state-metrics","chart_name":"kube-state-metrics","chart_source_name":"prometheus-community","ready":"True","revision":"5.16.4"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRelease","exported_namespace":"apps","name":"frontend-bff","chart_name":"service","chart_source_name":"app-charts","ready":"True","revision":"1.6.2","image_tag":"v1.11.2"},"value":[1794419200,"1"]}
				]}}`))
			case `up{job=~"flux|kube-state-metrics"}`:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[
					{"metric":{"cluster":"production","job":"flux","instance":"helm-controller"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","job":"kube-state-metrics","instance":"node1"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"dev","job":"flux","instance":"helm-controller-dev"},"value":[1794419200,"1"]}
				]}}`))
			case `max by (cluster, name) (workqueue_depth{job="flux"}) > 5`:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			default:
				http.NotFound(w, r)
			}
		case "/api/datasources/proxy/uid/loki/loki/api/v1/query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"source-controller"},"values":[["1794419148616545161","{\"level\":\"error\",\"name\":\"app-charts\",\"error\":\"failed to login to registry 'oci://registry.example.com/registry': Client.Timeout exceeded\"}"]]}]}}`))
		case "/helm-grafana/index.yaml":
			_, _ = w.Write([]byte("apiVersion: v1\nentries:\n  alloy:\n    - version: 1.13.1\n    - version: 1.15.0\n"))
		case "/helm-prom/index.yaml":
			_, _ = w.Write([]byte("apiVersion: v1\nentries:\n  kube-state-metrics:\n    - version: 5.16.4\n    - version: 5.25.1\n"))
		case "/v2/registry/service/tags/list":
			_, _ = w.Write([]byte(`{"tags":["1.6.2","1.6.3"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	ociURL = srv.URL

	// Local GitOps repo with intentional image.tag drift for frontend-bff.
	gitDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(gitDir, "apps", "production"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "apps", "production", "frontend-bff.yaml"), []byte(`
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
      tag: "v1.12.0"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Grafana.Datasources.LokiUID = "loki"
	cfg.Helm.GitOpsRepoPath = gitDir
	cfg.Helm.Repositories = []config.HelmRepoConfig{
		{Name: "app-charts", Type: "oci", URL: srv.URL + "/registry"},
	}
	cfg.Helm.PinnedCharts = map[string]config.PinnedChartCfg{
		"kube-state-metrics": {Version: "5.16.4", Reason: "k8s 1.24 compatibility"},
	}

	arsenal := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
		Loki:       clients.NewLokiClient(srv.URL, "", "loki", "tok", 5*time.Second),
		Helm:       clients.NewHelmClient(5 * time.Second),
	}

	w := NewHelmWatcher(cfg, arsenal)
	findings, errs := w.Run(context.Background(), time.Unix(1794419200, 0))
	if len(errs) != 0 {
		t.Fatalf("unexpected watcher errors: %+v", errs)
	}

	assertHas := func(substr string, wantSev model.Severity) {
		t.Helper()
		for _, f := range findings {
			if strings.Contains(f.Title, substr) {
				if wantSev != "" && f.Severity != wantSev {
					t.Errorf("finding %q severity = %s, want %s", f.Title, f.Severity, wantSev)
				}
				return
			}
		}
		t.Errorf("missing expected finding containing %q in %+v", substr, findings)
	}

	assertHas("Flux HelmRepository not ready (app-charts)", model.SeverityCritical)
	// auth-api has no failure logs of its own: it is held as a warning and
	// correlated under the critical app-charts root cause.
	assertHas("Flux HelmRelease not ready (auth-api)", model.SeverityWarning)
	assertHas("Flux Kustomization not ready (kafka-topics)", model.SeverityWarning)
	assertHas("Flux/Helm monitoring blind spot in dev", model.SeverityWarning)
	assertHas("Outdated Helm chart (minor): alloy 1.13.1 -> 1.15.0", model.SeverityWarning)
	assertHas("Helm chart pinned: kube-state-metrics@5.16.4", model.SeverityInfo)
	assertHas("Outdated Helm chart (patch): service 1.6.2 -> 1.6.3", model.SeverityInfo)
	assertHas("GitOps vs cluster image tag drift: apps/frontend-bff", model.SeverityWarning)
}

func TestDegradationWatcherWithTempoAndPyroscopeEnrichment(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			q := r.URL.Query().Get("query")
			switch {
			case strings.Contains(q, "rpc_server_call_duration_seconds_bucket"):
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","job":"offer-categories"},"value":[1794419200,"2.75"]}]}}`))
			case strings.Contains(q, "kube_pod_container_status_last_terminated_reason"):
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","namespace":"apps","pod":"search-abc","container":"search"},"value":[1794419200,"2"]}]}}`))
			default:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			}
		case "/api/datasources/proxy/uid/tempo/api/search":
			_, _ = w.Write([]byte(`{"traces":[{"traceID":"tr123","rootServiceName":"offer-categories","rootTraceName":"ListCategory","durationMs":2900,"serviceStats":{"offer-categories":{"spanCount":6,"errorCount":2}}}]}`))
		case "/api/datasources/proxy/uid/pyroscope/pyroscope/render":
			_, _ = w.Write([]byte(`{"flamebearer":{"names":["total","sql.Rows.Next"],"levels":[[0,100,0,0],[0,65,65,1]],"numTicks":100}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Grafana.Datasources.TempoUID = "tempo"
	cfg.Grafana.Datasources.PyroscopeUID = "pyroscope"

	arsenal := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
		Tempo:      clients.NewTempoClient(srv.URL, "", "tempo", "tok", 5*time.Second),
		Pyroscope:  clients.NewPyroscopeClient(srv.URL, "", "pyroscope", "tok", 5*time.Second),
	}

	w := NewDegradationWatcher(cfg, arsenal)
	findings, errs := w.Run(context.Background(), time.Unix(1794419200, 0))
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(findings) != 2 {
		t.Fatalf("got %d findings, want 2: %+v", len(findings), findings)
	}

	var latencyFinding *model.Finding
	for i := range findings {
		if strings.Contains(findings[i].Title, "gRPC p95 latency degraded") {
			latencyFinding = &findings[i]
		}
	}
	if latencyFinding == nil {
		t.Fatal("missing gRPC latency finding")
	}
	signals := map[string]bool{}
	for _, ev := range latencyFinding.Evidence {
		signals[ev.Signal] = true
	}
	if !signals["prometheus"] || !signals["tempo"] || !signals["pyroscope"] {
		t.Fatalf("expected prometheus+tempo+pyroscope enrichment, got signals=%+v", signals)
	}
}

func TestConnectionSpikeWatcherFiltersSteadyNoiseAndDetectsBursts(t *testing.T) {
	now := time.Unix(1794419200, 0).UTC()

	// Build 120 baseline points (1m step) + spike tail.
	buildSeries := func(baseVal, spikeVal float64) string {
		var pts []string
		for i := 120; i >= 0; i-- {
			ts := now.Add(-time.Duration(i) * time.Minute).Unix()
			val := baseVal
			if i <= 4 {
				val = spikeVal
			}
			pts = append(pts, fmt.Sprintf(`[%d,"%v"]`, ts, val))
		}
		return strings.Join(pts, ",")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query_range":
			q := r.URL.Query().Get("query")
			switch {
			case strings.Contains(q, "container_network_receive_errors_total"):
				// Steady 0.2/s Calico noise — MUST NOT trigger!
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"cluster":"dev","namespace":"calico-system","pod":"calico-node-abc"},"values":[` + buildSeries(0.2, 0.2) + `]}]}}`))
			case strings.Contains(q, "messaging_kafka_connect_errors_count_total"):
				// Zero baseline -> sudden 18 err/min burst!
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"cluster":"production","job":"leads-api"},"values":[` + buildSeries(0, 18) + `]}]}}`))
			default:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			}
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			// Freshness probe for the triggered kafka signal.
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","job":"leads-api","instance":"leads-api-0"},"value":[1794419200,"12"]}]}}`))
		case "/api/datasources/proxy/uid/loki/loki/api/v1/query":
			q := r.URL.Query().Get("query")
			if strings.Contains(q, `cluster="production"`) && strings.Contains(q, `[5m]`) {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"namespace":"flux-system","service_name":"source-controller"},"value":[1794419200,"45"]}]}}`))
			} else if strings.Contains(q, `cluster="production"`) && strings.Contains(q, `[1h]`) {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"namespace":"flux-system","service_name":"source-controller"},"value":[1794418900,"12"]}]}}`))
			} else {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			}
		case "/api/datasources/proxy/uid/loki/loki/api/v1/query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"source-controller"},"values":[["1794419148616545161","Get \"https://registry.example.com/v2/\": Client.Timeout exceeded"]]}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Grafana.Datasources.LokiUID = "loki"

	arsenal := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
		Loki:       clients.NewLokiClient(srv.URL, "", "loki", "tok", 5*time.Second),
	}

	w := NewConnectionSpikeWatcher(cfg, arsenal)
	findings, errs := w.Run(context.Background(), now)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(findings) != 2 {
		t.Fatalf("got %d findings, want exactly 2 (kafka connect + loki burst; steady calico ignored): %+v", len(findings), findings)
	}
	for _, f := range findings {
		if strings.Contains(f.Resource, "calico-node") {
			t.Fatalf("steady calico baseline noise should not trigger: %+v", f)
		}
	}
}

func TestConnectionSpikeWatcherSynthesizesClusterStorm(t *testing.T) {
	now := time.Unix(1794419200, 0).UTC()
	var pts []string
	for i := 5; i >= 0; i-- {
		pts = append(pts, fmt.Sprintf(`[%d,"120"]`, now.Add(-time.Duration(i)*time.Minute).Unix()))
	}
	valArr := strings.Join(pts, ",")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query_range":
			q := r.URL.Query().Get("query")
			if strings.Contains(q, "messaging_kafka_connect_errors_count_total") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
					`{"metric":{"cluster":"dev","job":"catalog-api"},"values":[` + valArr + `]},` +
					`{"metric":{"cluster":"dev","job":"notifier"},"values":[` + valArr + `]},` +
					`{"metric":{"cluster":"dev","job":"leads-api"},"values":[` + valArr + `]}` +
					`]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			// Freshness probe: all three jobs are still being scraped.
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[` +
				`{"metric":{"cluster":"dev","job":"catalog-api","instance":"catalog-api-0"},"value":[1794419200,"1"]},` +
				`{"metric":{"cluster":"dev","job":"notifier","instance":"notifier-0"},"value":[1794419200,"1"]},` +
				`{"metric":{"cluster":"dev","job":"leads-api","instance":"leads-api-0"},"value":[1794419200,"1"]}` +
				`]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Connections.LokiEnabled = false

	arsenal := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
	}
	w := NewConnectionSpikeWatcher(cfg, arsenal)
	findings, errs := w.Run(context.Background(), now)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}

	var rootFound int
	var depFound int
	for _, f := range findings {
		if f.RootCauseKey == "cluster-kafka-storm:dev" && f.Severity == model.SeverityCritical {
			rootFound++
		}
		if f.AffectedByKey == "cluster-kafka-storm:dev" {
			depFound++
		}
	}
	if rootFound != 1 || depFound != 3 {
		t.Fatalf("expected 1 storm root and 3 correlated children, got root=%d dep=%d findings=%+v", rootFound, depFound, findings)
	}
}

func TestHelmWatcherCorrelatesHelmChartsAndSkipsUnauthOCI(t *testing.T) {
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			q := r.URL.Query().Get("query")
			switch q {
			case "gotk_resource_info":
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[
					{"metric":{"cluster":"production","customresource_kind":"HelmRepository","exported_namespace":"apps","name":"app-charts","ready":"False","url":"oci://registry.example.com/registry"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmChart","exported_namespace":"apps","name":"app-search","chart_name":"service","ready":"False"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRelease","exported_namespace":"apps","name":"search","chart_name":"service","chart_source_name":"app-charts","ready":"True","revision":"1.6.2"},"value":[1794419200,"1"]}
				]}}`))
			case `max by (cluster, name) (workqueue_depth{job="flux"}) > 5`:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","name":"helmchart"},"value":[1794419200,"65"]}]}}`))
			default:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			}
		case "/token":
			w.WriteHeader(http.StatusUnauthorized)
		case "/v2/registry/service/tags/list":
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="cr",scope="repo:pull"`, srvURL))
			w.WriteHeader(http.StatusUnauthorized)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Agent.Clusters = []string{"production"}
	cfg.Helm.Repositories = []config.HelmRepoConfig{
		{Name: "app-charts", Type: "oci", URL: srv.URL + "/registry"},
	}

	arsenal := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
		Helm:       clients.NewHelmClient(5 * time.Second),
	}
	w := NewHelmWatcher(cfg, arsenal)
	findings, errs := w.Run(context.Background(), time.Unix(1794419200, 0))
	if len(errs) != 0 {
		t.Fatalf("expected 0 watcher errors on unauthenticated private OCI, got %+v", errs)
	}
	var correlatedChart, correlatedQueue, infoOCI bool
	for _, inc := range correlator.Correlate(findings) {
		if inc.RootCause.Resource != "HelmRepository apps/app-charts" {
			continue
		}
		for _, symptom := range inc.Impacted {
			switch symptom.Resource {
			case "HelmChart apps/app-search":
				correlatedChart = true
			case "workqueue/helmchart":
				correlatedQueue = true
			}
		}
	}
	for _, f := range findings {
		if strings.Contains(f.Title, "OCI chart registry requires credentials") && f.Severity == model.SeverityInfo {
			infoOCI = true
		}
	}
	if !correlatedChart || !correlatedQueue || !infoOCI {
		t.Fatalf("missing correlations/info: chart=%v queue=%v oci=%v findings=%+v", correlatedChart, correlatedQueue, infoOCI, findings)
	}
}

func TestDegradationFingerprintsStayStableAcrossFluctuationsAndPodRestarts(t *testing.T) {
	var tick int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/datasources/proxy/uid/prom/api/v1/query" {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			return
		}
		q := r.URL.Query().Get("query")
		switch {
		case strings.Contains(q, "rpc_response_status_code"):
			val := "24.6"
			if tick == 1 {
				val = "14.0"
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","job":"reviews-api"},"value":[1794419200,"%s"]}]}}`, val)))
		case strings.Contains(q, "node_filesystem_avail_bytes"):
			val := "86.3"
			if tick == 1 {
				val = "86.4"
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"monitoring","instance":"db-node-1","mountpoint":"/data"},"value":[1794419200,"%s"]}]}}`, val)))
		case strings.Contains(q, "kube_pod_container_status_waiting_reason"):
			pod := "authorization-6469955f5b-fhx7b"
			reason := "ImagePullBackOff"
			cronPod := "loyalty-recalculate-status-29907030-7wp4l"
			if tick == 1 {
				pod = "authorization-6469955f5b-mqng4"
				reason = "ErrImagePull"
				cronPod = "loyalty-recalculate-status-29907040-tzdq9"
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[
				{"metric":{"cluster":"production","namespace":"apps","pod":"%s","container":"authorization","reason":"%s"},"value":[1794419200,"1"]},
				{"metric":{"cluster":"production","namespace":"apps","pod":"%s","container":"loyalty-recalculate-status","reason":"%s"},"value":[1794419200,"1"]}
			]}}`, pod, reason, cronPod, reason)))
		case strings.Contains(q, "kube_pod_status_phase"):
			pod := "authorization-6469955f5b-fhx7b"
			if tick == 1 {
				pod = "authorization-6469955f5b-mqng4"
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","namespace":"apps","pod":"%s","phase":"Pending"},"value":[1794419200,"1"]}]}}`, pod)))
		case strings.Contains(q, "kube_deployment_spec_replicas"):
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","namespace":"apps","deployment":"authorization"},"value":[1794419200,"1"]}]}}`))
		default:
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Degradation.EnrichWithTraces = false
	cfg.Degradation.EnrichWithProfiles = false
	arsenal := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
	}
	w := NewDegradationWatcher(cfg, arsenal)

	tick = 0
	f1, errs1 := w.Run(context.Background(), time.Unix(1794419200, 0))
	if len(errs1) != 0 {
		t.Fatalf("tick 0 errors: %+v", errs1)
	}
	tick = 1
	f2, errs2 := w.Run(context.Background(), time.Unix(1794419320, 0))
	if len(errs2) != 0 {
		t.Fatalf("tick 1 errors: %+v", errs2)
	}
	if len(f1) != 6 || len(f2) != 6 {
		t.Fatalf("expected 6 findings per tick, got %d and %d", len(f1), len(f2))
	}
	for i := range f1 {
		if f1[i].Fingerprint != f2[i].Fingerprint {
			t.Fatalf("finding %d (%s -> %s) changed fingerprint across ticks: %s vs %s", i, f1[i].Title, f2[i].Title, f1[i].Fingerprint, f2[i].Fingerprint)
		}
	}
	if podWorkloadName("redis-0") != "redis-0" || podWorkloadName("my-proxy") != "my-proxy" {
		t.Fatalf("podWorkloadName stripped non-ephemeral names: %q %q", podWorkloadName("redis-0"), podWorkloadName("my-proxy"))
	}
}

func TestTargetDownRequiresSustainedFailure(t *testing.T) {
	if got := targetDownExpr(5 * time.Minute); got != `max_over_time(up[5m]) == 0` {
		t.Fatalf("target-down expression = %q", got)
	}
}

func TestNodeDiskHighExprIgnores(t *testing.T) {
	without := nodeDiskHighExpr(85, nil)
	if strings.Contains(without, "unless on") || !strings.HasSuffix(without, ") > 85.00") {
		t.Fatalf("unexpected expr without ignores: %q", without)
	}

	with := nodeDiskHighExpr(80, []config.NodeDiskIgnoreRule{
		{Instance: "node-1", MountpointRegex: "/|/home"},
		{MountpointRegex: "/var/tmp"},
	})
	want1 := ` unless on (instance, mountpoint) node_filesystem_size_bytes{instance="node-1", mountpoint=~"/|/home"}`
	want2 := ` unless on (instance, mountpoint) node_filesystem_size_bytes{mountpoint=~"/var/tmp"}`
	if !strings.Contains(with, want1) || !strings.Contains(with, want2) || !strings.HasSuffix(with, ") > 80.00") {
		t.Fatalf("unexpected expr with ignores: %q", with)
	}
}
