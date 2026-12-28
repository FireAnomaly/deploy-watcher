package infra

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestConnectionWatcherBacksOffFailingSignal(t *testing.T) {
	var containerCalls, otherCalls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		if strings.Contains(query, "container_network_receive_errors_total") {
			containerCalls.Add(1)
			http.Error(w, "query timeout", http.StatusGatewayTimeout)
			return
		}
		otherCalls.Add(1)
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Connections.Enabled = true
	cfg.Connections.LokiEnabled = false
	cfg.Connections.QueryBackoff = config.Duration{Duration: 10 * time.Minute}
	cfg.Agent.Clusters = []string{"production"}
	watcher := NewConnectionSpikeWatcher(cfg, detect.Arsenal{
		Prometheus: clients.NewPrometheusClient("", srv.URL, "", "", 2*time.Second),
	})
	start := time.Unix(1794419200, 0)

	_, errs := watcher.Run(context.Background(), start)
	if containerCalls.Load() != 1 || !hasStage(errs, "container_net_drops") {
		t.Fatalf("initial failure not attempted/reported: calls=%d errs=%+v", containerCalls.Load(), errs)
	}
	_, errs = watcher.Run(context.Background(), start.Add(2*time.Minute))
	if containerCalls.Load() != 1 {
		t.Fatalf("failing query retried inside backoff: calls=%d", containerCalls.Load())
	}
	if !hasBackoffError(errs, "container_net_drops") {
		t.Fatalf("backoff must stay visible instead of looking healthy: %+v", errs)
	}
	if otherCalls.Load() != 2*int64(len(connectionSignalSpecs())-1) {
		t.Fatalf("healthy signals were skipped: other=%d", otherCalls.Load())
	}
	_, _ = watcher.Run(context.Background(), start.Add(11*time.Minute))
	if containerCalls.Load() != 2 {
		t.Fatalf("backoff never retried after expiry: calls=%d", containerCalls.Load())
	}
}

func hasStage(errs []model.WatcherError, stage string) bool {
	for _, err := range errs {
		if err.Stage == stage {
			return true
		}
	}
	return false
}

func hasBackoffError(errs []model.WatcherError, stage string) bool {
	for _, err := range errs {
		if err.Stage == stage && strings.Contains(err.Error, "query backoff") {
			return true
		}
	}
	return false
}
