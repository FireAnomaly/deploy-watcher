package board

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestRenderIncludesOnlyDeploymentFindings(t *testing.T) {
	cfg := config.Default()
	cfg.Agent.Clusters = []string{"production", "dev"}
	report := model.Report{
		GeneratedAt: time.Unix(1794419200, 0).UTC(),
		Incidents: []model.Incident{
			{Severity: model.SeverityWarning, Cluster: "production", Title: "Outdated Helm chart", RootCause: model.Finding{Watcher: "helm", Maintenance: true}},
			{Severity: model.SeverityWarning, Cluster: "production", Title: "Deployment missing available replicas: apps/api", RootCause: model.Finding{Watcher: "degradation", Resource: "deployment/apps/api"}},
			{Severity: model.SeverityWarning, Cluster: "dev", Title: "Pod in phase Pending: apps/api", RootCause: model.Finding{Watcher: "degradation", Resource: "pod/apps/api"}},
			{Severity: model.SeverityCritical, Cluster: "production", Title: "PVC almost full", RootCause: model.Finding{Watcher: "degradation", Resource: "pvc/apps/data"}},
			{Severity: model.SeverityWarning, Cluster: "production", Title: "application HTTP 500", RootCause: model.Finding{Watcher: "applications", Resource: "service/apps/api"}},
		},
	}
	now := time.Unix(1794419200, 0).UTC()
	text := Render(cfg, report, now)
	for _, want := range []string{"Деплой-борд", "<b>production</b> — 2", "<b>dev</b> — 1", "Outdated Helm chart", "maintenance", "Deployment missing available replicas", "Pod in phase Pending"} {
		if !strings.Contains(text, want) {
			t.Fatalf("board missing %q:\n%s", want, text)
		}
	}
	for _, unwanted := range []string{"PVC almost full", "application HTTP 500"} {
		if strings.Contains(text, unwanted) {
			t.Fatalf("board included non-deployment finding %q:\n%s", unwanted, text)
		}
	}
}

func TestRenderShowsCleanBoard(t *testing.T) {
	cfg := config.Default()
	cfg.Agent.Clusters = []string{"production", "dev", "staging"}
	text := Render(cfg, model.Report{GeneratedAt: time.Unix(1794419200, 0).UTC()}, time.Unix(1794419200, 0).UTC())
	if !strings.Contains(text, "✅ Проблем с деплоями нет.") {
		t.Fatalf("clean board missing:\n%s", text)
	}
}

func TestUpdateSendsPinsAndEditsOneMessage(t *testing.T) {
	var mu sync.Mutex
	var methods []string
	var edits []map[string]any
	pinnedID := int64(0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
		var payload map[string]any
		_ = json.NewDecoder(r.Body).Decode(&payload)
		mu.Lock()
		methods = append(methods, method)
		if method == "editMessageText" {
			edits = append(edits, payload)
		}
		if method == "pinChatMessage" {
			if id, ok := payload["message_id"].(float64); ok {
				pinnedID = int64(id)
			}
		}
		currentPin := pinnedID
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch method {
		case "getChat":
			result := map[string]any{}
			if currentPin != 0 {
				result["pinned_message"] = map[string]any{"message_id": currentPin}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result})
		case "sendMessage":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"message_id": 42}})
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Agent.Clusters = []string{"production"}
	cfg.Telegram.ChatID = "100"
	cfg.Deployments.Enabled = true
	cfg.Deployments.StateFile = filepath.Join(t.TempDir(), "board.json")
	tg := clients.NewTelegramClient("token", srv.URL, "", 2*time.Second)
	b := New(cfg, tg)
	now := time.Unix(1794419200, 0).UTC()
	report := model.Report{
		GeneratedAt: now,
		Incidents: []model.Incident{{
			Severity: model.SeverityWarning,
			Cluster:  "production",
			Title:    "Deployment missing available replicas: apps/api",
			RootCause: model.Finding{
				Watcher:  "degradation",
				Resource: "deployment/apps/api",
			},
		}},
	}
	if err := b.Update(context.Background(), report, now); err != nil {
		t.Fatalf("first update: %v", err)
	}
	mu.Lock()
	first := append([]string(nil), methods...)
	mu.Unlock()
	if strings.Join(first, ",") != "getChat,sendMessage,pinChatMessage" {
		t.Fatalf("first calls = %v", first)
	}
	if _, err := os.Stat(cfg.Deployments.StateFile); err != nil {
		t.Fatalf("state file missing: %v", err)
	}

	mu.Lock()
	methods = nil
	mu.Unlock()
	if err := b.Update(context.Background(), report, now); err != nil {
		t.Fatalf("unchanged update: %v", err)
	}
	mu.Lock()
	if strings.Join(methods, ",") != "getChat" {
		t.Fatalf("unchanged board should only verify the pin: %v", methods)
	}
	mu.Unlock()

	// Manual unpin must re-pin the existing message, not create another one.
	mu.Lock()
	pinnedID = 0
	methods = nil
	mu.Unlock()
	if err := b.Update(context.Background(), report, now); err != nil {
		t.Fatalf("re-pin update: %v", err)
	}
	mu.Lock()
	if strings.Join(methods, ",") != "getChat,pinChatMessage" {
		t.Fatalf("re-pin calls = %v", methods)
	}
	methods = nil
	mu.Unlock()

	report.Incidents = append(report.Incidents, model.Incident{
		Severity: model.SeverityCritical,
		Cluster:  "production",
		Title:    "Pod in phase Pending: apps/api-123",
		RootCause: model.Finding{
			Watcher:  "degradation",
			Resource: "pod/apps/api-123",
		},
	})
	if err := b.Update(context.Background(), report, now.Add(2*time.Minute)); err != nil {
		t.Fatalf("edit update: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(methods, ",") != "getChat,editMessageText" {
		t.Fatalf("edit calls = %v", methods)
	}
	if len(edits) != 1 || int64(edits[0]["message_id"].(float64)) != 42 {
		t.Fatalf("edit payload = %+v", edits)
	}
}

func TestUpdateRecreatesDeletedBoard(t *testing.T) {
	var mu sync.Mutex
	var methods []string
	pinCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
		mu.Lock()
		methods = append(methods, method)
		if method == "pinChatMessage" {
			pinCalls++
		}
		call := pinCalls
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch method {
		case "getChat":
			_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
		case "pinChatMessage":
			if call == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"ok":false,"description":"Bad Request: message to pin not found"}`))
				return
			}
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "sendMessage":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"message_id": 43}})
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Agent.Clusters = []string{"production"}
	cfg.Telegram.ChatID = "100"
	cfg.Deployments.Enabled = true
	cfg.Deployments.StateFile = filepath.Join(t.TempDir(), "board.json")
	tg := clients.NewTelegramClient("token", srv.URL, "", 2*time.Second)
	b := New(cfg, tg)
	if err := b.save(state{ChatID: "100", MessageID: 42, TextHash: "old", Pinned: true}); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1794419200, 0).UTC()
	if err := b.Update(context.Background(), model.Report{GeneratedAt: now}, now); err != nil {
		t.Fatalf("update after deletion: %v", err)
	}
	mu.Lock()
	got := append([]string(nil), methods...)
	mu.Unlock()
	if strings.Join(got, ",") != "getChat,pinChatMessage,sendMessage,pinChatMessage" {
		t.Fatalf("recreate calls = %v", got)
	}
	st, err := b.load()
	if err != nil {
		t.Fatal(err)
	}
	if st.MessageID != 43 || !st.Pinned {
		t.Fatalf("recreated state = %+v", st)
	}
}
