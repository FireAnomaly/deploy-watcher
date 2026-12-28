package clients

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTelegramClientDirectAndTGProxy(t *testing.T) {
	var gotDirectPath string
	var gotDirectChat any
	var gotThread any
	var gotProxyToken, gotProxyChat, gotProxyThread string
	var gotProxyBody map[string]string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bot123:abc/getMe":
			_, _ = w.Write([]byte(`{"ok":true,"result":{"id":123,"is_bot":true,"username":"endministator_bot"}}`))
		case "/bot123:abc/getUpdates":
			_, _ = w.Write([]byte(`{"ok":true,"result":[{"update_id":10,"message":{"message_id":1,"chat":{"id":-100123,"type":"supergroup"},"text":"/check"}}]}`))
		case "/bot123:abc/sendMessage":
			gotDirectPath = r.URL.Path
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotDirectChat = body["chat_id"]
			gotThread = body["message_thread_id"]
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/alert":
			gotProxyToken = r.Header.Get("X-BOT-TOKEN")
			gotProxyChat = r.Header.Get("X-CHAT-ID")
			gotProxyThread = r.Header.Get("X-THREAD-ID")
			_ = json.NewDecoder(r.Body).Decode(&gotProxyBody)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	tg := NewTelegramClient("123:abc", srv.URL, "", 5*time.Second)

	me, err := tg.GetMe(ctx)
	if err != nil || me.Username != "endministator_bot" {
		t.Fatalf("GetMe unexpected: err=%v me=%+v", err, me)
	}
	ups, err := tg.GetUpdates(ctx, 0, 1)
	if err != nil || len(ups) != 1 || ups[0].Message.Text != "/check" {
		t.Fatalf("GetUpdates unexpected: err=%v ups=%+v", err, ups)
	}
	if err := tg.SendDirectHTML(ctx, "-100123", "101", "<b>ok</b>"); err != nil {
		t.Fatalf("SendDirectHTML: %v", err)
	}
	if gotDirectPath != "/bot123:abc/sendMessage" || gotDirectChat != "-100123" || gotThread != float64(101) {
		t.Fatalf("unexpected direct sendMessage: path=%q chat=%v thread=%v", gotDirectPath, gotDirectChat, gotThread)
	}

	proxyTG := NewTelegramClient("123:abc", srv.URL, srv.URL+"/alert", 5*time.Second)
	if err := proxyTG.SendHTML(ctx, "-100123", "2", "<b>alert</b>"); err != nil {
		t.Fatalf("SendHTML tgproxy: %v", err)
	}
	if gotProxyToken != "123:abc" || gotProxyChat != "-100123" || gotProxyThread != "2" || gotProxyBody["message"] != "<b>alert</b>" {
		t.Fatalf("unexpected tgproxy call: tok=%q chat=%q thread=%q body=%+v", gotProxyToken, gotProxyChat, gotProxyThread, gotProxyBody)
	}
}

func TestChunkTelegramMessageSplitsOnParagraphs(t *testing.T) {
	p1 := strings.Repeat("a", 50)
	p2 := strings.Repeat("b", 50)
	p3 := strings.Repeat("c", 50)
	chunks := ChunkTelegramMessage(p1+"\n\n"+p2+"\n\n"+p3, 110)
	if len(chunks) != 2 {
		t.Fatalf("expected 2 chunks, got %d: %v", len(chunks), chunks)
	}
}

func TestChunkTelegramHTMLKeepsAllAlertsWithLongExploreURLsTogether(t *testing.T) {
	longURL := "https://grafana.example.com/explore?schemaVersion=1&panes=" + strings.Repeat("a", 1500)
	var b strings.Builder
	b.WriteString("<b>Endministator · Новые/активные алерты (5)</b>\nКластеры: <code>production, dev</code>")
	for i := 1; i <= 5; i++ {
		b.WriteString("\n\n")
		b.WriteString("🔴 <b>Alert ")
		b.WriteString(strings.Repeat("x", 40))
		b.WriteString("</b> · <code>production</code>\n⏱ 23:48:04\nSummary text\n📊 <a href=\"")
		b.WriteString(longURL)
		b.WriteString("\">Grafana Explore</a>")
	}

	chunks := ChunkTelegramHTML(b.String(), telegramMaxVisibleUTF16, telegramMaxEntities, telegramMaxRawBytes)
	if len(chunks) != 1 {
		t.Fatalf("expected all 5 alerts (~8KB raw HTML, ~600 visible chars) in 1 chunk, got %d chunks", len(chunks))
	}
}

func TestChunkTelegramHTMLBalancesTagsAndAddsContinuation(t *testing.T) {
	longLine := "<b>" + strings.Repeat("слово ", 40) + "<a href=\"https://grafana.example.com/explore?q=" + strings.Repeat("z", 200) + "\">Grafana Explore</a></b>"
	chunks := ChunkTelegramHTML(longLine, 120, 10, 2000)
	if len(chunks) < 2 {
		t.Fatalf("expected multiple chunks for oversized formatted line, got %d", len(chunks))
	}
	for i, ch := range chunks {
		if hasUnbalancedHTMLTags(ch) {
			t.Fatalf("chunk %d has unbalanced HTML tags: %q", i, ch)
		}
		if strings.Contains(ch, "https://grafana.example.com/explore?q=") && !strings.Contains(ch, "\">Grafana Explore</a>") {
			t.Fatalf("chunk %d sliced inside <a href> tag: %q", i, ch)
		}
	}

	var sent []string
	var sendCount int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bot123:tok/sendMessage" {
			http.NotFound(w, r)
			return
		}
		sendCount++
		if sendCount == 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 1","parameters":{"retry_after":1}}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if txt, ok := body["text"].(string); ok {
			sent = append(sent, txt)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tg := NewTelegramClient("123:tok", srv.URL, "", 5*time.Second)
	// Force multi-chunk via entity/text count (> 3800 visible chars).
	var huge strings.Builder
	huge.WriteString("<b>Endministator · Новые/активные алерты (4)</b>")
	for i := range 4 {
		huge.WriteString("\n\n")
		huge.WriteString("🔴 <b>Alert ")
		huge.WriteRune(rune('A' + i))
		huge.WriteString("</b>\n")
		huge.WriteString(strings.Repeat("описание проблемы ", 70))
	}
	if err := tg.SendHTML(context.Background(), "-100123", "", huge.String()); err != nil {
		t.Fatalf("SendHTML multi-chunk with 429 retry failed: %v", err)
	}
	if len(sent) < 2 {
		t.Fatalf("expected >= 2 sent messages, got %d", len(sent))
	}
	if !strings.Contains(sent[1], "(продолжение 2/") {
		t.Fatalf("expected continuation marker on 2nd chunk, got %q", sent[1])
	}
}

func TestTelegramClientHTML400FallbackStripsTags(t *testing.T) {
	var modes []any
	var texts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		modes = append(modes, body["parse_mode"])
		if txt, ok := body["text"].(string); ok {
			texts = append(texts, txt)
		}
		if body["parse_mode"] == "HTML" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"description":"Bad Request: can't parse entities"}`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tg := NewTelegramClient("123:tok", srv.URL, "", 5*time.Second)
	longHTML := "<b>Title &amp; Check</b>\n<a href=\"https://grafana.example.com/explore?" + strings.Repeat("x", 4500) + "\">Grafana Explore</a>"
	if err := tg.SendDirectHTML(context.Background(), "-100123", "", longHTML); err != nil {
		t.Fatalf("SendDirectHTML fallback failed: %v", err)
	}
	if len(texts) != 2 || modes[0] != "HTML" || modes[1] != nil {
		t.Fatalf("unexpected fallback calls: modes=%v texts=%v", modes, texts)
	}
	if strings.Contains(texts[1], "<a ") || strings.Contains(texts[1], "<b>") || !strings.Contains(texts[1], "Title & Check") {
		t.Fatalf("expected stripped plain text in fallback, got %q", texts[1])
	}
}
