package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/correlator"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type changingWatcher struct {
	findings []model.Finding
	errors   []model.WatcherError
}

func (w *changingWatcher) Name() string { return "degradation" }
func (w *changingWatcher) Run(context.Context, time.Time) ([]model.Finding, []model.WatcherError) {
	return append([]model.Finding(nil), w.findings...), w.errors
}

func deliveryEngine(t *testing.T, cfg config.Config, ars detect.Arsenal, w *changingWatcher) *Engine {
	t.Helper()
	st, err := correlator.LoadState(cfg.Agent.StateFile)
	if err != nil {
		t.Fatal(err)
	}
	return &Engine{cfg: cfg, arsenal: ars, state: st, detectors: []detect.Detector{w}}
}

func TestDeliveryRetryIsIndependentAndPersistent(t *testing.T) {
	var webhookCalls, telegramCalls atomic.Int64
	var webhookOK atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/webhook" {
			webhookCalls.Add(1)
			if !webhookOK.Load() {
				http.Error(w, "unavailable", 503)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		telegramCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Agent.Clusters = []string{"production"}
	cfg.Notify.WebhookURL = srv.URL + "/webhook"
	cfg.Telegram.APIURL = srv.URL
	cfg.Telegram.ChatID = "-100"
	ars := detect.Arsenal{Telegram: clients.NewTelegramClient("test", srv.URL, "", time.Second)}
	watcher := &changingWatcher{findings: []model.Finding{{Watcher: "degradation", Category: model.CategoryDegradation, Cluster: "production", Resource: "node/a", Title: "Disk full", Severity: model.SeverityWarning}}}
	now := time.Unix(1794419200, 0)
	eng := deliveryEngine(t, cfg, ars, watcher)
	report, sent := eng.RunOnce(context.Background(), now, true)
	if len(sent) != 1 || len(report.Errors) != 1 || report.Errors[0].Stage != "webhook_notify" || report.Stats.WatcherErrors != 1 {
		t.Fatalf("initial partial delivery: sent=%+v report=%+v", sent, report)
	}
	// Reload state as after process restart: retry only the failed destination.
	eng = deliveryEngine(t, cfg, ars, watcher)
	report, sent = eng.RunOnce(context.Background(), now.Add(time.Minute), true)
	if len(sent) != 0 || len(report.Errors) != 1 || webhookCalls.Load() != 2 || telegramCalls.Load() != 1 {
		t.Fatalf("retry duplicated successful channel or suppressed failed channel: webhook=%d telegram=%d sent=%d errors=%+v", webhookCalls.Load(), telegramCalls.Load(), len(sent), report.Errors)
	}
	webhookOK.Store(true)
	report, sent = eng.RunOnce(context.Background(), now.Add(2*time.Minute), true)
	if len(sent) != 1 || len(report.Errors) != 0 || webhookCalls.Load() != 3 || telegramCalls.Load() != 1 {
		t.Fatalf("recovery failed: webhook=%d telegram=%d sent=%d errors=%+v", webhookCalls.Load(), telegramCalls.Load(), len(sent), report.Errors)
	}
	eng = deliveryEngine(t, cfg, ars, watcher)
	_, sent = eng.RunOnce(context.Background(), now.Add(3*time.Minute), true)
	if len(sent) != 0 || webhookCalls.Load() != 3 || telegramCalls.Load() != 1 {
		t.Fatal("successful delivery not persisted")
	}
}

func TestTelegramTopicsAndAnnotationsAcknowledgeSeparately(t *testing.T) {
	var goodTopic, badTopic, annotations atomic.Int64
	var recovered atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/annotations" {
			if !recovered.Load() {
				http.Error(w, "annotation unavailable", 503)
				return
			}
			annotations.Add(1)
			_, _ = w.Write([]byte(`{"id":1}`))
			return
		}
		var payload struct {
			Thread int64 `json:"message_thread_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
			http.Error(w, "bad payload", 400)
			return
		}
		if payload.Thread == 2 {
			goodTopic.Add(1)
		} else {
			badTopic.Add(1)
			if !recovered.Load() {
				http.Error(w, "topic unavailable", 503)
				return
			}
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Grafana.URL = srv.URL
	cfg.Notify.GrafanaAnnotateIncident = true
	cfg.Telegram.APIURL = srv.URL
	cfg.Telegram.ChatID = "-100"
	cfg.Telegram.ThreadIDs = map[string]string{"degradation": "2", "connection": "4"}
	ars := detect.Arsenal{Telegram: clients.NewTelegramClient("test", srv.URL, "", time.Second), Grafana: clients.NewGrafanaClient(srv.URL, "", time.Second)}
	// The test counts one HTTP call per destination per scan; pin the classic
	// transport so a failing rich attempt + fallback cannot double the count.
	ars.Telegram.SetRichMessagesEnabled(false)
	watcher := &changingWatcher{findings: []model.Finding{
		{Watcher: "degradation", Category: model.CategoryDegradation, Resource: "node/a", Title: "Disk full", Severity: model.SeverityCritical},
		{Watcher: "degradation", Category: model.CategoryConnection, Resource: "node/b", Title: "Connections failed", Severity: model.SeverityWarning},
	}}
	eng := deliveryEngine(t, cfg, ars, watcher)
	now := time.Unix(1794419200, 0)
	report, _ := eng.RunOnce(context.Background(), now, true)
	if len(report.Errors) != 2 || report.Stats.WatcherErrors != 2 {
		t.Fatalf("delivery errors not reported: %+v", report)
	}
	recovered.Store(true)
	eng = deliveryEngine(t, cfg, ars, watcher)
	report, sent := eng.RunOnce(context.Background(), now.Add(time.Minute), true)
	if len(report.Errors) != 0 || len(sent) != 2 || goodTopic.Load() != 1 || badTopic.Load() != 2 || annotations.Load() != 1 {
		t.Fatalf("destinations not independent: good=%d bad=%d annotations=%d sent=%d errors=%+v", goodTopic.Load(), badTopic.Load(), annotations.Load(), len(sent), report.Errors)
	}
	eng = deliveryEngine(t, cfg, ars, watcher)
	_, sent = eng.RunOnce(context.Background(), now.Add(2*time.Minute), true)
	if len(sent) != 0 || goodTopic.Load() != 1 || badTopic.Load() != 2 || annotations.Load() != 1 {
		t.Fatal("successful topic/annotation acknowledgements were not persisted")
	}
}

func TestIncompleteWatcherAlertsWithoutResolvingActiveIncident(t *testing.T) {
	var sends atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { sends.Add(1); w.WriteHeader(http.StatusNoContent) }))
	defer srv.Close()
	cfg := config.Default()
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Agent.Clusters = []string{"production"}
	cfg.Notify.WebhookURL = srv.URL
	finding := model.Finding{Watcher: "degradation", Category: model.CategoryDegradation, Cluster: "production", Resource: "node/a", Title: "Disk full", Severity: model.SeverityCritical}
	watcher := &changingWatcher{findings: []model.Finding{finding}}
	eng := deliveryEngine(t, cfg, detect.Arsenal{}, watcher)
	now := time.Unix(1794419200, 0)
	eng.RunOnce(context.Background(), now, true)
	watcher.findings = nil
	watcher.errors = []model.WatcherError{{Watcher: "degradation", Stage: "query", Error: "source unavailable"}}
	report, _ := eng.RunOnce(context.Background(), now.Add(time.Minute), true)
	if len(report.Incidents) != 1 || report.Incidents[0].Category != model.CategoryObservability || len(report.Errors) != 1 || sends.Load() != 2 {
		t.Fatalf("incomplete scan was not alerted: %+v sends=%d", report, sends.Load())
	}
	watcher.errors = nil
	watcher.findings = []model.Finding{finding}
	eng.RunOnce(context.Background(), now.Add(2*time.Minute), true)
	if sends.Load() != 2 {
		t.Fatal("missing data incorrectly resolved active incident")
	}
	watcher.findings = nil
	eng.RunOnce(context.Background(), now.Add(3*time.Minute), true)
	watcher.findings = []model.Finding{finding}
	_, sent := eng.RunOnce(context.Background(), now.Add(4*time.Minute), true)
	if sends.Load() != 3 || len(sent) != 1 || sent[0].Occurrences != 1 {
		t.Fatalf("recurrent outage not alerted: sends=%d sent=%+v", sends.Load(), sent)
	}
}
