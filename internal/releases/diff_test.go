package releases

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

func TestPostPushDiffDetectsNewLogAndLatencyRegressionAndEnrichesOnDemand(t *testing.T) {
	var tempoCalls, pyroCalls atomic.Int32
	now := time.Unix(1700000000, 0).UTC()
	applied := now.Add(-20 * time.Minute)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/prom/api/v1/query_range"):
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1700000000,"100000000"],[1700000120,"105000000"],[1700000240,"102000000"],[1700000360,"101000000"]]}]}}`))
		case strings.Contains(r.URL.Path, "/prom/api/v1/query"):
			q := r.URL.Query().Get("query")
			if strings.Contains(q, "histogram_quantile") {
				// Base p95 = 34ms (before applied), Post p95 = 92ms
				ts := r.URL.Query().Get("time")
				val := "92"
				if strings.HasPrefix(ts, "1699998500") {
					val = "34"
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"status": "success",
					"data": map[string]any{
						"resultType": "vector",
						"result":     []any{map[string]any{"metric": map[string]string{}, "value": []any{1700000000, val}}},
					},
				})
				return
			}
			if strings.Contains(q, "rpc_server_call_duration_seconds_count") && !strings.Contains(q, "rpc_response_status_code") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1700000000,"10"]}]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		case strings.Contains(r.URL.Path, "/loki/loki/api/v1/query_range"):
			// Return 0 errors for baseline, 5 identical new errors for post
			start := r.URL.Query().Get("start")
			if strings.HasPrefix(start, "1699996") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"auth-api"},"values":[["1700000000000000000","{\"error\":\"redis: nil pointer in refreshSession\"}"],["1700000001000000000","{\"error\":\"redis: nil pointer in refreshSession\"}"]]}]}}`))
		case strings.Contains(r.URL.Path, "/tempo/api/search"):
			tempoCalls.Add(1)
			_, _ = w.Write([]byte(`{"traces":[{"traceID":"abc123","rootServiceName":"auth-api","rootTraceName":"/auth.Service/Refresh","durationMs":98}]}`))
		case strings.Contains(r.URL.Path, "/pyro/pyroscope/render"):
			pyroCalls.Add(1)
			_, _ = w.Write([]byte(`{"flamebearer":{"names":["","auth.(*Store).GetToken"],"levels":[[0,100,80,1]],"numTicks":100}}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	ars := detect.Arsenal{
		Prometheus: clients.NewPrometheusClient(srv.URL, srv.URL+"/prom", "prom", "", time.Second),
		Loki:       clients.NewLokiClient(srv.URL, srv.URL+"/loki", "loki", "", time.Second),
		Tempo:      clients.NewTempoClient(srv.URL, srv.URL+"/tempo", "tempo", "", time.Second),
		Pyroscope:  clients.NewPyroscopeClient(srv.URL, srv.URL+"/pyro", "pyro", "", time.Second),
	}
	rel := &TrackedRelease{
		ID:        "a1b2c3d-production",
		ShortSHA:  "a1b2c3d",
		Subject:   "fix auth token refresh",
		Cluster:   "production",
		AppliedAt: applied,
		Services: []TrackedService{{
			Name:        "auth-api",
			Namespace:   "apps",
			DiffSummary: "image: v1.8.1 → v1.8.2",
		}},
	}
	known := map[string]KnownLogFamily{}
	rep := EvaluatePostPushDiff(context.Background(), cfg, ars, known, rel, now)
	if !rep.HasProblems {
		t.Fatal("expected PostPushDiff to detect problems")
	}
	if len(rep.Services) != 1 {
		t.Fatalf("got %d services, want 1", len(rep.Services))
	}
	sd := rep.Services[0]
	if len(sd.LogDiffs) != 1 || sd.LogDiffs[0].Kind != "NEW" {
		t.Fatalf("expected 1 NEW log diff, got %+v", sd.LogDiffs)
	}
	if !sd.GRPCP95Degraded {
		t.Fatal("expected gRPC p95 degradation")
	}
	if tempoCalls.Load() != 1 || pyroCalls.Load() != 1 {
		t.Fatalf("expected 1 tempo and 1 pyroscope call on problem, got tempo=%d pyro=%d", tempoCalls.Load(), pyroCalls.Load())
	}
	card := RenderFinalCard(rel, rep)
	if !strings.Contains(card, "NEW") || !strings.Contains(card, "auth.(*Store).GetToken") {
		t.Fatalf("unexpected rendered card:\n%s", card)
	}
}
