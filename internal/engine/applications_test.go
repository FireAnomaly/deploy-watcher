package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/correlator"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type pilotWatcher struct {
	findings []model.Finding
	errors   []model.WatcherError
}

func (*pilotWatcher) Name() string { return "applications" }
func (w *pilotWatcher) Run(context.Context, time.Time) ([]model.Finding, []model.WatcherError) {
	return append([]model.Finding(nil), w.findings...), w.errors
}
func (*pilotWatcher) Statuses() []model.CheckStatus {
	return []model.CheckStatus{{Watcher: "applications", Cluster: "production", Namespace: "apps", Service: "api-gateway", State: "unknown", Shadow: true}}
}

func TestApplicationShadowDoesNotExportOrAcknowledge(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "shadow evidence must not leave the process", http.StatusInternalServerError)
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Applications.Enabled = true
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Notify.WebhookURL = srv.URL
	cfg.Notify.GrafanaAnnotateIncident = true
	cfg.Telegram.ChatID = "-100"
	state, err := correlator.LoadState(cfg.Agent.StateFile)
	if err != nil {
		t.Fatal(err)
	}
	watcher := &pilotWatcher{
		findings: []model.Finding{{Watcher: "applications", Category: model.CategoryApplication, Cluster: "production", Service: "api-gateway", Resource: "reviews", Title: "pilot-only-evidence", Severity: model.SeverityCritical}},
		errors:   []model.WatcherError{{Watcher: "applications", Stage: "telemetry", Error: "pilot-only-source-error"}},
	}
	eng := &Engine{cfg: cfg, state: state, detectors: []detect.Detector{watcher}, arsenal: detect.Arsenal{
		Grafana:    clients.NewGrafanaClient(srv.URL, "test", time.Second),
		Telegram:   clients.NewTelegramClient("test", srv.URL, "", time.Second),
		OpenRouter: clients.NewOpenRouterClient("test", srv.URL, "test", time.Second, 100, true),
	}}
	report, sent := eng.RunOnce(context.Background(), time.Unix(1794419200, 0), true)
	if calls.Load() != 0 || len(sent) != 0 || len(report.Incidents) != 2 || len(report.Checks) != 1 {
		t.Fatalf("shadow leaked or disappeared from local report: calls=%d sent=%+v report=%+v", calls.Load(), sent, report)
	}
	for _, record := range state.Records {
		if len(record.Deliveries) != 0 {
			t.Fatal("shadow evidence acknowledged without delivery")
		}
	}
	visible, err := json.Marshal(ReportForExport(cfg, report))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(visible), "pilot-only") || strings.Contains(string(visible), `"watcher":"applications"`) {
		t.Fatalf("external report retained shadow details: %s", visible)
	}
}

func TestApplicationShadowDoesNotLeakThroughOtherWebhook(t *testing.T) {
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		body = string(payload)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Agent.StateFile = ""
	cfg.Notify.WebhookURL = srv.URL
	state, _ := correlator.LoadState("")
	app := &pilotWatcher{findings: []model.Finding{{Watcher: "applications", Category: model.CategoryApplication, Cluster: "production", Resource: "reviews", Title: "pilot-only-evidence", Severity: model.SeverityWarning}}}
	infra := &changingWatcher{findings: []model.Finding{{Watcher: "degradation", Category: model.CategoryDegradation, Cluster: "production", Resource: "node-a", Title: "Disk full", Severity: model.SeverityWarning}}}
	eng := &Engine{cfg: cfg, state: state, detectors: []detect.Detector{app, infra}}
	_, sent := eng.RunOnce(context.Background(), time.Unix(1794419200, 0), true)
	if len(sent) != 1 || sent[0].RootCause.Watcher != "degradation" || !strings.Contains(body, "Disk full") || strings.Contains(body, "pilot-only-evidence") {
		t.Fatalf("shadow and real delivery crossed boundaries: sent=%+v body=%s", sent, body)
	}
}

func TestApplicationOneShotPersistsHistoryAndUnknownCannotResolve(t *testing.T) {
	now := time.Unix(1794419200, 0)
	var failed, empty atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/loki/api/v1/query_range") {
			if failed.Load() {
				http.Error(w, "source down", http.StatusServiceUnavailable)
				return
			}
			if empty.Load() {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[]}}`))
				return
			}
			line := `{"level":"ERROR","http.method":"GET","http.path":"/api/v1/reviews","http.status_code":500,"error":"5 NOT_FOUND: Offer not found"}`
			payload := map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": []any{map[string]any{"stream": map[string]string{"cluster": "production", "namespace": "apps", "service_name": "api-gateway", "level": "ERROR"}, "values": [][2]string{{fmt.Sprint(now.Add(-time.Minute).UnixNano()), line}}}}}}
			_ = json.NewEncoder(w).Encode(payload)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": []any{map[string]any{"metric": map[string]string{}, "value": [2]any{now.Unix(), fmt.Sprint(now.Unix())}}}}})
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Agent.Clusters = []string{"production"}
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Applications.Enabled = true
	cfg.Applications.Services = []config.ApplicationService{{Cluster: "production", Namespace: "apps", Name: "api-gateway", MinCount: 5, Telemetry: []config.ApplicationTelemetry{{Name: "pipeline", Query: "last_success", MaxAge: config.Duration{Duration: time.Hour}}}}}
	ars := detect.Arsenal{Loki: clients.NewLokiClient("", srv.URL, "", "", time.Second), Prometheus: clients.NewPrometheusClient("", srv.URL, "", "", time.Second)}
	newEngine := func() *Engine {
		eng, err := New(cfg, ars, []string{"applications"})
		if err != nil {
			t.Fatal(err)
		}
		return eng
	}
	eng := newEngine()
	// A bot command can construct its engine before a watch scan saves state.
	staleSnapshot := newEngine()
	first, _ := eng.RunOnce(context.Background(), now, false)
	if len(first.Errors) != 0 || len(first.Findings) != 1 || first.Findings[0].Severity != model.SeverityWarning {
		t.Fatalf("new family was not detected: %+v", first)
	}
	eng = staleSnapshot
	second, _ := eng.RunOnce(context.Background(), now.Add(time.Minute), false)
	if len(second.Errors) != 0 || len(second.Findings) != 1 || second.Findings[0].Severity != model.SeverityInfo || first.Findings[0].Fingerprint != second.Findings[0].Fingerprint {
		t.Fatalf("restart lost known-family identity: %+v", second)
	}
	fingerprint := first.Incidents[0].Fingerprint
	failed.Store(true)
	eng.RunOnce(context.Background(), now.Add(2*time.Minute), false)
	eng = newEngine()
	if !eng.state.Records[fingerprint].Active {
		t.Fatal("source failure resolved a previously active incident")
	}
	failed.Store(false)
	empty.Store(true)
	eng.RunOnce(context.Background(), now.Add(3*time.Minute), false)
	eng = newEngine()
	if eng.state.Records[fingerprint].Active {
		t.Fatal("confirmed absence did not close the incident")
	}
}

func TestLearnedFamilyRetriesFailedDeliveryButDoesNotFlushShadowBaseline(t *testing.T) {
	for _, initiallyShadow := range []bool{false, true} {
		t.Run(fmt.Sprintf("initial_shadow=%t", initiallyShadow), func(t *testing.T) {
			var calls atomic.Int64
			var available atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				if !available.Load() {
					http.Error(w, "delivery unavailable", http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer srv.Close()
			cfg := config.Default()
			cfg.Applications.Enabled = true
			cfg.Applications.Shadow = initiallyShadow
			cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
			cfg.Notify.WebhookURL = srv.URL
			state, err := correlator.LoadState(cfg.Agent.StateFile)
			if err != nil {
				t.Fatal(err)
			}
			watcher := &pilotWatcher{findings: []model.Finding{{Watcher: "applications", Category: model.CategoryApplication, Cluster: "production", Service: "api-gateway", Resource: "reviews", Title: "Review request failed", Severity: model.SeverityWarning}}}
			eng := &Engine{cfg: cfg, state: state, detectors: []detect.Detector{watcher}}
			now := time.Unix(1794419200, 0)
			eng.RunOnce(context.Background(), now, true)
			watcher.findings[0].Severity = model.SeverityInfo
			eng.cfg.Applications.Shadow = false
			available.Store(true)
			report, sent := eng.RunOnce(context.Background(), now.Add(time.Minute), true)
			if initiallyShadow {
				if calls.Load() != 0 || len(sent) != 0 || report.Incidents[0].Severity != model.SeverityInfo {
					t.Fatalf("shadow baseline was flushed on activation: calls=%d report=%+v sent=%+v", calls.Load(), report, sent)
				}
			} else {
				if calls.Load() != 2 || len(sent) != 1 || report.Incidents[0].Severity != model.SeverityWarning {
					t.Fatalf("learning suppressed failed delivery retry: calls=%d report=%+v sent=%+v", calls.Load(), report, sent)
				}
				report, sent = eng.RunOnce(context.Background(), now.Add(2*time.Minute), true)
				if calls.Load() != 2 || len(sent) != 0 || report.Incidents[0].Severity != model.SeverityInfo {
					t.Fatalf("acknowledged warning kept sending: calls=%d report=%+v sent=%+v", calls.Load(), report, sent)
				}
			}
		})
	}
}
