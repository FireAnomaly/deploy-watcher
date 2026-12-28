package infra

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"net/http"
	"net/http/httptest"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
)

func spikeSeries(baseVal, spikeVal float64, now time.Time) string {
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

func TestConnectionSpikeSkipsEmptyClusterAndShowsIdentity(t *testing.T) {
	now := time.Unix(1796014800, 0).UTC()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query_range":
			q := r.URL.Query().Get("query")
			if strings.Contains(q, "messaging_kafka_read_errors_count_total") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
					// Spiking series without a cluster label: unattributable, must be skipped.
					`{"metric":{"job":"worker-api"},"values":[` + spikeSeries(0, 12, now) + `]},` +
					// The same job in dev with a pod identity: reported with that identity.
					`{"metric":{"cluster":"dev","job":"worker-api","instance":"worker-api-5f7d584b58-xbdtt-1"},"values":[` + spikeSeries(0, 12, now) + `]}` +
					`]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"dev","job":"worker-api","instance":"worker-api-5f7d584b58-xbdtt-1"},"value":[1796014800,"1"]}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Connections.LokiEnabled = false

	w := NewConnectionSpikeWatcher(cfg, detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
	})
	findings, errs := w.Run(context.Background(), now)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(findings) != 1 {
		t.Fatalf("got %d findings, want only the dev series: %+v", len(findings), findings)
	}
	f := findings[0]
	if f.Cluster != "dev" {
		t.Fatalf("cluster = %q, want dev", f.Cluster)
	}
	if !strings.Contains(f.Summary, "instance=worker-api-5f7d584b58-xbdtt-1") {
		t.Fatalf("summary misses pod identity: %q", f.Summary)
	}
	if f.AffectedByKey != "" {
		t.Fatalf("lone client spike must not claim a broker root: %q", f.AffectedByKey)
	}
}

func TestKafkaStormProductionMergesUnderBrokerRoot(t *testing.T) {
	now := time.Unix(1796014800, 0).UTC()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query_range":
			q := r.URL.Query().Get("query")
			if strings.Contains(q, "messaging_kafka_connect_errors_count_total") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
					`{"metric":{"cluster":"production","job":"catalog-api"},"values":[` + spikeSeries(0, 120, now) + `]},` +
					`{"metric":{"cluster":"production","job":"notifier"},"values":[` + spikeSeries(0, 120, now) + `]},` +
					`{"metric":{"cluster":"production","job":"leads-api"},"values":[` + spikeSeries(0, 120, now) + `]}` +
					`]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[` +
				`{"metric":{"cluster":"production","job":"catalog-api","instance":"catalog-api-0"},"value":[1796014800,"1"]},` +
				`{"metric":{"cluster":"production","job":"notifier","instance":"notifier-0"},"value":[1796014800,"1"]},` +
				`{"metric":{"cluster":"production","job":"leads-api","instance":"leads-api-0"},"value":[1796014800,"1"]}` +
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
	cfg.Connections.KafkaBrokerHosts = map[string]string{"production": "broker-1"}

	w := NewConnectionSpikeWatcher(cfg, detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
	})
	findings, errs := w.Run(context.Background(), now)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}

	var root, deps int
	for _, f := range findings {
		if f.RootCauseKey == "kafka:broker-1" {
			root++
		}
		if f.AffectedByKey == "kafka:broker-1" {
			deps++
		}
	}
	if root != 1 || deps != 3 {
		t.Fatalf("production storm must merge under kafka:broker-1: root=%d deps=%d findings=%+v", root, deps, findings)
	}

	// Without kafka_broker_hosts mapping, storm uses synthetic cluster-kafka-storm key.
	cfg.Connections.KafkaBrokerHosts = nil
	w2 := NewConnectionSpikeWatcher(cfg, detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
	})
	findings2, errs2 := w2.Run(context.Background(), now)
	if len(errs2) != 0 {
		t.Fatalf("unexpected errors (no broker map): %+v", errs2)
	}
	var stormRoot, stormDeps int
	for _, f := range findings2 {
		if f.RootCauseKey == "cluster-kafka-storm:production" {
			stormRoot++
		}
		if f.AffectedByKey == "cluster-kafka-storm:production" {
			stormDeps++
		}
	}
	if stormRoot != 1 || stormDeps != 3 {
		t.Fatalf("unmapped storm must use cluster-kafka-storm:production: root=%d deps=%d findings=%+v", stormRoot, stormDeps, findings2)
	}
}

func TestKafkaIOErrorsAreInformational(t *testing.T) {
	for _, spec := range connectionSignalSpecs() {
		if spec.id == "kafka_io_errors" && !spec.infoOnly {
			t.Fatal("kafka read/write errors must stay informational; alert on lag or stalled partitions")
		}
	}
}
