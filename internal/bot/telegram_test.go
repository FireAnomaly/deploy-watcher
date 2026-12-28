package bot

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

func TestTelegramBotHandleCommandsAndAllowlist(t *testing.T) {
	var sentTexts []string
	var sentThreads []any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			q := r.URL.Query().Get("query")
			if q == "gotk_resource_info" {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","customresource_kind":"HelmRepository","exported_namespace":"apps","name":"app-charts","ready":"False"},"value":[1794419200,"1"]}]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		case "/api/datasources/proxy/uid/prom/api/v1/query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/api/datasources/proxy/uid/loki/loki/api/v1/query", "/api/datasources/proxy/uid/loki/loki/api/v1/query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		case "/api/health":
			_, _ = w.Write([]byte(`{"database":"ok","version":"13.2.3"}`))
		case "/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"gen-ask","choices":[{"message":{"role":"assistant","content":"В production недоступен HelmRepository app-charts."}}]}`))
		case "/bot123:tok/sendChatAction":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/bot123:tok/sendMessage":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if txt, ok := body["text"].(string); ok {
				sentTexts = append(sentTexts, txt)
			}
			sentThreads = append(sentThreads, body["message_thread_id"])
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Grafana.Datasources.LokiUID = "loki"
	cfg.Agent.Clusters = []string{"production"}
	cfg.Helm.CheckUpstream = false
	cfg.Telegram.Enabled = true
	cfg.Telegram.BotToken = "123:tok"
	cfg.Telegram.APIURL = srv.URL
	cfg.Telegram.ChatID = "-100999"
	cfg.OpenRouter.Enabled = true
	cfg.OpenRouter.BaseURL = srv.URL
	cfg.OpenRouter.APIKey = "sk-test"

	arsenal := detect.Arsenal{
		Grafana:    clients.NewGrafanaClient(srv.URL, "tok", 5*time.Second),
		Prometheus: clients.NewPrometheusClient(srv.URL, "", "prom", "tok", 5*time.Second),
		Loki:       clients.NewLokiClient(srv.URL, "", "loki", "tok", 5*time.Second),
		OpenRouter: clients.NewOpenRouterClient("sk-test", srv.URL, "openrouter/free", 5*time.Second, 512, false),
	}
	tg := clients.NewTelegramClient("123:tok", srv.URL, "", 5*time.Second)

	b := NewTelegramBot(cfg, arsenal, tg)
	b.botUser = clients.TGUser{Username: "endministator_bot"}

	if b.isChatAllowed(-100777) {
		t.Fatal("expected unauthorized chat to be rejected when ChatID is configured")
	}
	if !b.isChatAllowed(-100999) {
		t.Fatal("expected configured ChatID to be allowed")
	}

	ctx := context.Background()
	b.HandleMessage(ctx, clients.TGMessage{
		Chat: clients.TGChat{ID: -100777, Type: "supergroup"},
		Text: "/helm@endministator_bot",
	})
	if len(sentTexts) != 0 {
		t.Fatal("unauthorized command produced a reply")
	}
	b.HandleMessage(ctx, clients.TGMessage{
		Chat:            clients.TGChat{ID: -100999, Type: "supergroup"},
		MessageThreadID: 101,
		Text:            "/helm@endministator_bot",
	})
	b.HandleMessage(ctx, clients.TGMessage{
		Chat: clients.TGChat{ID: -100999, Type: "supergroup"},
		Text: "/ask почему упал app-charts?",
	})
	b.HandleMessage(ctx, clients.TGMessage{
		Chat: clients.TGChat{ID: -100999, Type: "supergroup"},
		Text: "/status",
	})

	if len(sentTexts) < 5 {
		t.Fatalf("expected 5 telegram replies (helm ack+reply, ask ack+reply, status), got %d: %v", len(sentTexts), sentTexts)
	}
	if sentThreads[0] != float64(101) {
		t.Fatalf("unexpected /helm ack thread: %v", sentThreads[0])
	}
	if !strings.Contains(sentTexts[1], "app-charts") || sentThreads[1] != float64(101) {
		t.Fatalf("unexpected /helm reply or thread: text=%q thread=%v", sentTexts[1], sentThreads[1])
	}
	if !strings.Contains(sentTexts[3], "app-charts") || !strings.Contains(sentTexts[3], "production") {
		t.Fatalf("unexpected /ask reply: %q", sentTexts[3])
	}
	if !strings.Contains(sentTexts[4], "v13.2.3") {
		t.Fatalf("unexpected /status reply: %q", sentTexts[4])
	}
}

func TestChatAccessDefaultsDenyAndRunRejectsUnsafePolicy(t *testing.T) {
	tests := []struct {
		name    string
		chatID  string
		allowed []int64
		all     bool
		want    bool
		valid   bool
	}{
		{name: "missing"},
		{name: "username", chatID: "@publicchannel"},
		{name: "malformed", chatID: "-123oops"},
		{name: "overflow", chatID: "9223372036854775808"},
		{name: "numeric", chatID: " -123 ", want: true, valid: true},
		{name: "other numeric", chatID: "-456", valid: true},
		{name: "allowlist", allowed: []int64{-123}, want: true, valid: true},
		{name: "allowlist takes precedence", chatID: "-123", allowed: []int64{-456}, valid: true},
		{name: "explicit public", all: true, want: true, valid: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config.Default()
			cfg.Telegram.ChatID = tt.chatID
			cfg.Telegram.AllowedChatIDs = tt.allowed
			cfg.Telegram.AllowAllChats = tt.all
			b := NewTelegramBot(cfg, detect.Arsenal{}, nil)
			if got := b.isChatAllowed(-123); got != tt.want {
				t.Fatalf("chat access = %v, want %v", got, tt.want)
			}
			if b.hasChatAccessPolicy() != tt.valid {
				t.Fatal("unexpected policy validation")
			}
			if !tt.valid {
				err := b.Run(context.Background(), false)
				if err == nil || !strings.Contains(err.Error(), "allowed_chat_ids") {
					t.Fatalf("Run must reject unsafe policy before connecting: %v", err)
				}
				b.HandleMessage(context.Background(), clients.TGMessage{
					Chat: clients.TGChat{ID: -123}, Text: "/help",
				})
			}
		})
	}
}

func TestCommandWorkersBoundAdmissionAndDiscardQueueOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, commandWorkerCount)
	var calls atomic.Int32
	queue, wait := startCommandWorkers(ctx, func(ctx context.Context, _ clients.TGMessage) {
		calls.Add(1)
		started <- struct{}{}
		<-ctx.Done()
	})
	for range commandWorkerCount {
		queue <- clients.TGMessage{}
	}
	for range commandWorkerCount {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("worker did not start")
		}
	}
	for range commandQueueCapacity {
		select {
		case queue <- clients.TGMessage{}:
		default:
			t.Fatal("queue rejected command before capacity")
		}
	}
	select {
	case queue <- clients.TGMessage{}:
		t.Fatal("unbounded admission accepted excess command")
	default:
	}
	cancel()
	done := make(chan struct{})
	go func() {
		wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown waited on queued commands")
	}
	if got := calls.Load(); got != commandWorkerCount {
		t.Fatalf("queued commands ran during cancellation: calls=%d", got)
	}
}

func TestParseAlertCallback(t *testing.T) {
	for _, tc := range []struct {
		data       string
		wantAction string
		wantOK     bool
	}{
		{"ack:0123456789abcdef", "ack", true},
		{"s1:0123456789abcdef", "s1", true},
		{"s4:0123456789abcdef", "s4", true},
		{"s24:0123456789abcdef", "s24", true},
		{"ack:short", "", false},
		{"ack:", "", false},
		{"boom:0123456789abcdef", "", false},
		{"no-colon", "", false},
	} {
		action, fp, ok := parseAlertCallback(tc.data)
		if ok != tc.wantOK || action != tc.wantAction {
			t.Errorf("parseAlertCallback(%q) = %q,%v, want %q,%v", tc.data, action, ok, tc.wantAction, tc.wantOK)
		}
		if ok && len(fp) != 16 {
			t.Errorf("fingerprint length = %d, want 16", len(fp))
		}
	}
}
