package engine

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/correlator"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestPushAIContextIsScopedToDeliveredIncidents(t *testing.T) {
	var mu sync.Mutex
	var llmBodies, telegramBodies []string
	var webhookBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := string(raw)
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/chat/completions":
			llmBodies = append(llmBodies, body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"gen","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{\"summary\":\"Сводка\",\"incidents\":{}}"}}]}`))
		case strings.Contains(r.URL.Path, "/sendMessage"):
			telegramBodies = append(telegramBodies, body)
			_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1}}`))
		case r.URL.Path == "/webhook":
			webhookBody = body
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Applications.Enabled = false
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Agent.Clusters = []string{"production"}
	cfg.Notify.WebhookURL = srv.URL + "/webhook"
	cfg.Telegram.APIURL = srv.URL
	cfg.Telegram.ChatID = "-100"
	cfg.Telegram.ThreadIDs = map[string]string{"degradation": "2", "helm": "101"}
	cfg.OpenRouter.Enabled = true
	cfg.OpenRouter.BaseURL = srv.URL
	cfg.OpenRouter.APIKey = "sk-test"
	cfg.OpenRouter.Model = "test-model"

	state, err := correlator.LoadState(cfg.Agent.StateFile)
	if err != nil {
		t.Fatal(err)
	}
	watcher := &changingWatcher{findings: []model.Finding{
		{Watcher: "degradation", Category: model.CategoryDegradation, Cluster: "production", Resource: "node/a", Title: "Disk full", Summary: "disk detail", Severity: model.SeverityWarning},
		{Watcher: "helm", Category: model.CategoryHelm, Cluster: "production", Resource: "HelmRelease apps/auth-api", Title: "Flux HelmRelease not ready (auth-api)", Summary: "rel detail", Severity: model.SeverityWarning},
	}}
	eng := &Engine{cfg: cfg, state: state, detectors: []detect.Detector{watcher}, arsenal: detect.Arsenal{
		Telegram:   clients.NewTelegramClient("test", srv.URL, "", time.Second),
		OpenRouter: clients.NewOpenRouterClient("sk-test", srv.URL, "test-model", time.Second, 100, false),
	}}
	report, sent := eng.RunOnce(context.Background(), time.Unix(1794419200, 0), true)
	if len(sent) != 2 || len(report.Errors) != 0 {
		t.Fatalf("send failed: sent=%+v errors=%+v", sent, report.Errors)
	}
	if len(llmBodies) != 3 {
		t.Fatalf("expected one scoped analysis per distinct destination set (webhook + 2 topics), got %d", len(llmBodies))
	}
	single, combined := 0, 0
	for _, body := range llmBodies {
		hasDisk := strings.Contains(body, "Disk full")
		hasFlux := strings.Contains(body, "Flux HelmRelease not ready (auth-api)")
		switch {
		case hasDisk && hasFlux:
			combined++
		case hasDisk != hasFlux:
			single++
		default:
			t.Fatalf("prompt contains no delivered incident: %s", body)
		}
	}
	if single != 2 || combined != 1 {
		t.Fatalf("scopes leaked across destinations: single=%d combined=%d bodies=%v", single, combined, llmBodies)
	}
	if !strings.Contains(webhookBody, "Disk full") || !strings.Contains(webhookBody, "auth-api") {
		t.Fatalf("webhook lost its combined incident set: %s", webhookBody)
	}
	if len(telegramBodies) != 2 {
		t.Fatalf("expected two topic messages, got %d", len(telegramBodies))
	}
	for _, body := range telegramBodies {
		if strings.Contains(body, "Disk full") && strings.Contains(body, "auth-api") {
			t.Fatalf("topic message leaked an incident from another topic: %s", body)
		}
	}
}

func TestMaintenanceAlertsStayReportOnlyByDefault(t *testing.T) {
	var webhookCalls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		webhookCalls++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Notify.WebhookURL = srv.URL
	state, err := correlator.LoadState(cfg.Agent.StateFile)
	if err != nil {
		t.Fatal(err)
	}
	finding := model.Finding{Watcher: "helm", Category: model.CategoryHelm, Cluster: "production", Resource: "chart/x", Title: "Outdated Helm chart", Severity: model.SeverityWarning, Maintenance: true}
	eng := &Engine{cfg: cfg, state: state, detectors: []detect.Detector{&changingWatcher{findings: []model.Finding{finding}}}}
	report, sent := eng.RunOnce(context.Background(), time.Unix(1794419200, 0), true)
	if webhookCalls != 0 || len(sent) != 0 || len(report.Incidents) != 1 {
		t.Fatalf("maintenance finding changed visibility or push policy: calls=%d sent=%d incidents=%d", webhookCalls, len(sent), len(report.Incidents))
	}
	cfg.Notify.IncludeMaintenance = true
	state, _ = correlator.LoadState(cfg.Agent.StateFile)
	eng = &Engine{cfg: cfg, state: state, detectors: []detect.Detector{&changingWatcher{findings: []model.Finding{finding}}}}
	_, sent = eng.RunOnce(context.Background(), time.Unix(1794419200, 0), true)
	if webhookCalls != 1 || len(sent) != 1 {
		t.Fatalf("maintenance opt-in did not enable push: calls=%d sent=%+v", webhookCalls, sent)
	}
}

func TestLLMAnalysisOnlyRunsForDeliveredIncidents(t *testing.T) {
	var llmCalls, webhookCalls int
	var llmBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/chat/completions":
			llmCalls++
			raw, _ := io.ReadAll(r.Body)
			llmBody = string(raw)
			_, _ = w.Write([]byte(`{"id":"gen","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{\"summary\":\"Сводка\",\"incidents\":{}}"}}]}`))
		case "/webhook":
			webhookCalls++
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Agent.Cooldown = config.Duration{Duration: time.Hour}
	cfg.Notify.WebhookURL = srv.URL + "/webhook"
	cfg.OpenRouter.Enabled = true
	cfg.OpenRouter.BaseURL = srv.URL
	cfg.OpenRouter.APIKey = "sk-test"
	state, _ := correlator.LoadState(cfg.Agent.StateFile)
	watcher := &changingWatcher{findings: []model.Finding{
		{Watcher: "degradation", Category: model.CategoryDegradation, Cluster: "production", Resource: "node/a", Title: "Delivered alert", Severity: model.SeverityWarning},
		{Watcher: "degradation", Category: model.CategoryDegradation, Cluster: "production", Resource: "node/b", Title: "Maintenance-only alert", Severity: model.SeverityWarning, Maintenance: true},
	}}
	eng := &Engine{cfg: cfg, state: state, detectors: []detect.Detector{watcher}, arsenal: detect.Arsenal{
		OpenRouter: clients.NewOpenRouterClient("sk-test", srv.URL, "test-model", time.Second, 100, false),
	}}
	now := time.Unix(1794419200, 0)
	eng.RunOnce(context.Background(), now, true)
	if webhookCalls != 1 || llmCalls != 1 {
		t.Fatalf("expected delivered-only analysis: webhook=%d llm=%d", webhookCalls, llmCalls)
	}
	if !strings.Contains(llmBody, "Delivered alert") || strings.Contains(llmBody, "Maintenance-only alert") {
		t.Fatalf("LLM saw non-delivered incident: %s", llmBody)
	}
	// A quiet cooldown tick must not call the model or push again.
	eng.RunOnce(context.Background(), now.Add(2*time.Minute), true)
	if webhookCalls != 1 || llmCalls != 1 {
		t.Fatalf("quiet cooldown tick re-sent: webhook=%d llm=%d", webhookCalls, llmCalls)
	}
}
