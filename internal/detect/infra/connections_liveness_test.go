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

const promProxyPath = "/api/datasources/proxy/uid/prom"

// livenessSpikeSeries keeps this file independent of the attribution tests:
// one flat baseline minute-by-minute, then a five-minute burst.
func livenessSpikeSeries(baseVal, spikeVal float64, now time.Time) string {
	points := make([]string, 0, 121)
	for i := 120; i >= 0; i-- {
		val := baseVal
		if i <= 4 {
			val = spikeVal
		}
		points = append(points, fmt.Sprintf(`[%d,"%v"]`, now.Add(-time.Duration(i)*time.Minute).Unix(), val))
	}
	return strings.Join(points, ",")
}

// kafkaIOProbeServer answers the kafka_io_errors range query with a spiking
// series and the freshness probe either with a matching live counter (live)
// or with nothing (the pod stopped being scraped).
func kafkaIOProbeServer(t *testing.T, live bool) *httptest.Server {
	t.Helper()
	now := time.Unix(1796014800, 0).UTC()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case promProxyPath + "/api/v1/query_range":
			if !strings.Contains(r.URL.Query().Get("query"), "messaging_kafka_read_errors_count_total") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{` +
				`"metric":{"cluster":"production","job":"public-search-betav2","instance":"public-search-betav2-5d575f7f98-lb9sg-1"},` +
				`"values":[` + livenessSpikeSeries(0, 27, now) + `]}]}}`))
		case promProxyPath + "/api/v1/query":
			if !live {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{` +
				`"metric":{"cluster":"production","job":"public-search-betav2","instance":"public-search-betav2-5d575f7f98-lb9sg-1","node_id":"1001"},` +
				`"value":[1796014800,"1"]}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestConnectionSpikeSkipsSeriesThatStoppedReporting(t *testing.T) {
	now := time.Unix(1796014800, 0).UTC()
	srv := kafkaIOProbeServer(t, false)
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
	if len(findings) != 0 {
		t.Fatalf("spike on a series with no fresh samples must be dropped: %+v", findings)
	}
}

func TestConnectionSpikeKeepsLiveSeriesAndOmitsDegenerateStats(t *testing.T) {
	now := time.Unix(1796014800, 0).UTC()
	srv := kafkaIOProbeServer(t, true)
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
		t.Fatalf("live series must keep its finding: %+v", findings)
	}
	f := findings[0]
	if !strings.Contains(f.Summary, "baseline flat at zero") {
		t.Fatalf("summary must name the flat baseline: %q", f.Summary)
	}
	if strings.Contains(f.Summary, "z=") || strings.Contains(f.Summary, "ratio") {
		t.Fatalf("degenerate z/ratio must not be presented as evidence: %q", f.Summary)
	}
	if _, ok := f.Evidence[0].Details["zscore"]; ok {
		t.Fatalf("degenerate z-score must not be recorded: %+v", f.Evidence[0].Details)
	}
}

func TestEveryConnectionSignalDeclaresLivenessSelectors(t *testing.T) {
	for _, spec := range connectionSignalSpecs() {
		if len(liveMetricsBySignal[spec.id]) == 0 {
			t.Errorf("signal %q has no liveness selectors; its spikes would trust extrapolated rates", spec.id)
		}
	}
}
