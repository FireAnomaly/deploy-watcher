package infra

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
)

func TestDegradationRuleModesAndDigestRouting(t *testing.T) {
	var queried []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		queried = append(queried, q)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(q, "kube_node_status_condition") {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","node":"n1"},"value":[1700000000,"0"]}]}}`))
			return
		}
		if strings.Contains(q, "node_nf_conntrack_entries") {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","instance":"n1"},"value":[1700000000,"85"]}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Degradation.Mode = config.ModeRealtime
	cfg.Degradation.DefaultRuleMode = config.ModeDigest
	cfg.Degradation.RuleModes = map[string]config.DeliveryMode{
		"node_not_ready": config.ModeRealtime,
		"cpu_throttling": config.ModeOff,
	}

	ars := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "", time.Second),
	}
	w := NewDegradationWatcher(cfg, ars)
	findings, errs := w.Run(context.Background(), time.Unix(1700000000, 0).UTC())
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	for _, q := range queried {
		if strings.Contains(q, "container_cpu_cfs_throttled_periods_total") {
			t.Fatalf("cpu_throttling rule should be skipped when mode=off, got query: %s", q)
		}
	}
	var gotNode, gotConntrack bool
	for _, f := range findings {
		switch {
		case strings.Contains(f.Title, "NotReady"):
			gotNode = true
			if f.DigestOnly {
				t.Fatal("node_not_ready should not be DigestOnly")
			}
		case strings.Contains(f.Title, "Conntrack"):
			gotConntrack = true
			if !f.DigestOnly {
				t.Fatal("conntrack_high should be DigestOnly via default_rule_mode=digest")
			}
		}
	}
	if !gotNode || !gotConntrack {
		t.Fatalf("expected both node and conntrack findings, got: %+v", findings)
	}
}

func TestConnectionsEnrichmentModeSkipsRealtimeScanAndEnrichesOnDemand(t *testing.T) {
	var promCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		promCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "vector",
				"result": []any{
					map[string]any{
						"metric": map[string]string{"cluster": "production"},
						"value":  []any{1700000000, "0.42"},
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Connections.Mode = config.ModeEnrichment

	ars := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "", time.Second),
	}
	w := NewConnectionSpikeWatcher(cfg, ars)
	findings, errs := w.Run(context.Background(), time.Unix(1700000000, 0).UTC())
	if len(findings) != 0 || len(errs) != 0 {
		t.Fatalf("enrichment mode must skip realtime scan, got findings=%d errs=%d", len(findings), len(errs))
	}
	if promCalls.Load() != 0 {
		t.Fatalf("expected 0 prometheus calls in enrichment mode, got %d", promCalls.Load())
	}

	samples := EnrichServiceConnections(context.Background(), cfg, ars, "production", "apps", "auth-api", time.Unix(1700000000-600, 0), time.Unix(1700000000, 0))
	if len(samples) == 0 {
		t.Fatal("expected on-demand enrichment samples")
	}
}

func TestHelmWeeklyUpstreamModeSkipsRealtimeUpstreamCheck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Query().Get("query"), "gotk_resource_info") {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","customresource_kind":"HelmRelease","exported_namespace":"apps","name":"app","ready":"True"},"value":[1700000000,"1"]}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Helm.UpstreamMode = config.ModeWeekly
	cfg.Helm.CheckUpstream = true

	ars := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "", time.Second),
		Helm:       clients.NewHelmClient(time.Second),
	}
	w := NewHelmWatcher(cfg, ars)
	findings, errs := w.Run(context.Background(), time.Unix(1700000000, 0).UTC())
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(findings) != 0 {
		t.Fatalf("expected 0 findings when upstream_mode=weekly, got %+v", findings)
	}
}
