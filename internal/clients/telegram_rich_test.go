package clients

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func richTestMarkup() *TGInlineKeyboardMarkup {
	return &TGInlineKeyboardMarkup{InlineKeyboard: [][]TGInlineKeyboardButton{{
		{Text: "✅ svc", CallbackData: "ack:0123456789abcdef"},
	}}}
}

func TestSendAlertUsesSingleRichMessage(t *testing.T) {
	var richCalls, plainCalls atomic.Int32
	var gotPayload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/sendRichMessage"):
			richCalls.Add(1)
			_ = json.Unmarshal(body, &gotPayload)
			_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			plainCalls.Add(1)
			_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tg := NewTelegramClient("tok", srv.URL, "", 5*time.Second)
	err := tg.SendAlert(context.Background(), "-100123456789", "101", "<b>digest</b><br>rich", "<b>digest</b>\nclassic", richTestMarkup())
	if err != nil {
		t.Fatalf("SendAlert: %v", err)
	}
	if richCalls.Load() != 1 || plainCalls.Load() != 0 {
		t.Fatalf("want exactly one rich call and no plain sends: rich=%d plain=%d", richCalls.Load(), plainCalls.Load())
	}
	rich, ok := gotPayload["rich_message"].(map[string]any)
	if !ok || rich["html"] != "<b>digest</b><br>rich" {
		t.Fatalf("bad rich_message payload: %v", gotPayload)
	}
	if gotPayload["message_thread_id"].(float64) != 101 {
		t.Fatalf("thread id not propagated: %v", gotPayload)
	}
	markup, ok := gotPayload["reply_markup"].(map[string]any)
	if !ok || len(markup["inline_keyboard"].([]any)) != 1 {
		t.Fatalf("keyboard not propagated: %v", gotPayload)
	}
}

func TestSendAlertFallsBackAndLatchesWhenRichUnknown(t *testing.T) {
	var richCalls, plainCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/sendRichMessage"):
			richCalls.Add(1)
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":404,"description":"Not Found"}`))
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			plainCalls.Add(1)
			_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tg := NewTelegramClient("tok", srv.URL, "", 5*time.Second)
	if err := tg.SendAlert(context.Background(), "1", "", "first-rich", "first-classic", nil); err != nil {
		t.Fatalf("first SendAlert must fall back, not fail: %v", err)
	}
	if richCalls.Load() != 1 || plainCalls.Load() != 1 {
		t.Fatalf("want rich attempt + plain fallback: rich=%d plain=%d", richCalls.Load(), plainCalls.Load())
	}
	if err := tg.SendAlert(context.Background(), "1", "", "second-rich", "second-classic", nil); err != nil {
		t.Fatalf("second SendAlert: %v", err)
	}
	if richCalls.Load() != 1 || plainCalls.Load() != 2 {
		t.Fatalf("unsupported method must latch off: rich=%d plain=%d", richCalls.Load(), plainCalls.Load())
	}
}

func TestSendAlertFallsBackOnRichContentErrorWithoutLatching(t *testing.T) {
	var richCalls, plainCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/sendRichMessage"):
			richCalls.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: can't parse rich message"}`))
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			plainCalls.Add(1)
			_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tg := NewTelegramClient("tok", srv.URL, "", 5*time.Second)
	if err := tg.SendAlert(context.Background(), "1", "", "x-rich", "x-classic", nil); err != nil {
		t.Fatalf("SendAlert must fall back: %v", err)
	}
	if err := tg.SendAlert(context.Background(), "1", "", "y-rich", "y-classic", nil); err != nil {
		t.Fatalf("SendAlert must fall back: %v", err)
	}
	if richCalls.Load() != 2 || plainCalls.Load() != 2 {
		t.Fatalf("content errors must not latch rich off: rich=%d plain=%d", richCalls.Load(), plainCalls.Load())
	}
}
