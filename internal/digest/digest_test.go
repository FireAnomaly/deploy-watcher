package digest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestCollectAggregatesLogErrors(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query().Get("query")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "vector",
				"result": []map[string]any{
					{
						"metric": map[string]string{"namespace": "apps", "service_name": "notifier"},
						"value":  []any{float64(1794419200), "3"},
					},
					{
						"metric": map[string]string{"namespace": "apps", "service_name": "api-gateway"},
						"value":  []any{float64(1794419200), "42"},
					},
				},
			},
		})
	}))
	defer srv.Close()

	loki := clients.NewLokiClient("", srv.URL, "", "", 2*time.Second)
	cfg := config.Default()
	cfg.Digest.Lookback = config.Duration{Duration: time.Hour}
	cfg.Digest.MaxGroups = 1

	now := time.Unix(1794419200, 0).UTC()
	summary := Collect(context.Background(), cfg, loki, model.Report{
		GeneratedAt: now,
		Clusters:    []string{"production"},
		Stats:       model.ReportStats{TotalIncidents: 1, CriticalCount: 1},
		Incidents: []model.Incident{{
			Fingerprint: "abc",
			Severity:    model.SeverityCritical,
			Title:       "MySQL replica down",
			Cluster:     "production",
			RootCause:   model.Finding{Maintenance: true},
		}},
	}, "production", now)

	if !strings.Contains(gotQuery, `{cluster="production", level=~"(?i)error"}`) {
		t.Fatalf("query missing production error selector: %q", gotQuery)
	}
	if !strings.Contains(gotQuery, "count_over_time") || !strings.Contains(gotQuery, "[1h]") {
		t.Fatalf("query missing hourly aggregation: %q", gotQuery)
	}
	if summary.LogError != "" {
		t.Fatalf("unexpected log error: %s", summary.LogError)
	}
	if summary.LogTotal != 45 || len(summary.LogGroups) != 1 || summary.LogHidden != 1 {
		t.Fatalf("aggregate wrong: total=%v groups=%+v hidden=%d", summary.LogTotal, summary.LogGroups, summary.LogHidden)
	}
	if summary.LogGroups[0].Service != "api-gateway" || summary.LogGroups[0].Count != 42 {
		t.Fatalf("groups not sorted by count: %+v", summary.LogGroups)
	}

	summary.AISummary = "**Факт** `code` <script>alert(1)</script>"
	summary.LogSamples = []LogSample{{
		Timestamp: now,
		Namespace: "apps",
		Service:   "api-gateway",
		Line:      `{"message":"grpc client request","error":"deadline exceeded"}`,
	}}
	rendered := RenderTelegram(summary)
	for _, want := range []string{"Сводка · production", "MySQL replica down", "maintenance", "level=error", "cluster=production", "Всего: <b>45</b>", "apps/api-gateway", "… ещё 1 групп", "Последние ошибки:", "grpc client request | deadline exceeded", "<b>Факт</b>", "<code>code</code>", "&lt;script&gt;"} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered digest missing %q:\n%s", want, rendered)
		}
	}
	if strings.Contains(rendered, "<script>") {
		t.Fatalf("AI output was not escaped:\n%s", rendered)
	}
}

func TestCollectReportsLokiFailureAsUnknown(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "loki unavailable", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	loki := clients.NewLokiClient("", srv.URL, "", "", 2*time.Second)
	summary := Collect(context.Background(), config.Default(), loki, model.Report{}, "production", time.Now().UTC())
	if summary.LogError == "" {
		t.Fatal("expected Loki failure to be recorded")
	}
	rendered := RenderTelegram(summary)
	if !strings.Contains(rendered, "Не удалось получить агрегат") {
		t.Fatalf("failure not shown in digest:\n%s", rendered)
	}
	if strings.Contains(rendered, "не найдено") {
		t.Fatalf("failed query must not claim absence of errors:\n%s", rendered)
	}
}

func TestSendSplitsReportsPerCluster(t *testing.T) {
	var lokiQueries []string
	lokiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		lokiQueries = append(lokiQueries, query)
		cluster, service, count := "production", "bff", "2"
		if strings.Contains(query, `cluster="dev"`) {
			cluster, service, count = "dev", "dev-api", "7"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "vector",
				"result": []map[string]any{{
					"metric": map[string]string{"cluster": cluster, "namespace": "apps", "service_name": service},
					"value":  []any{float64(1794419200), count},
				}},
			},
		})
	}))
	defer lokiSrv.Close()

	var tgHTML []string
	tgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			RichMessage struct {
				HTML string `json:"html"`
			} `json:"rich_message"`
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
		tgHTML = append(tgHTML, payload.RichMessage.HTML)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer tgSrv.Close()

	cfg := config.Default()
	cfg.Digest.Clusters = []string{"production", "dev"}
	cfg.Telegram.ChatID = "42"
	now := time.Unix(1794419200, 0).UTC()
	report := model.Report{
		GeneratedAt: now,
		Clusters:    []string{"production", "dev"},
		Incidents: []model.Incident{
			{Fingerprint: "p", Severity: model.SeverityWarning, Cluster: "production", Title: "prod incident"},
			{Fingerprint: "d", Severity: model.SeverityCritical, Cluster: "dev", Title: "dev incident"},
		},
	}
	loki := clients.NewLokiClient("", lokiSrv.URL, "", "", 2*time.Second)
	tg := clients.NewTelegramClient("token", tgSrv.URL, "", 2*time.Second)

	if err := Send(context.Background(), cfg, loki, tg, nil, report, now); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if len(tgHTML) != 2 {
		t.Fatalf("expected one message per cluster, got %d: %+v", len(tgHTML), tgHTML)
	}
	if len(lokiQueries) != 2 {
		t.Fatalf("expected one Loki aggregate per cluster, got %d: %+v", len(lokiQueries), lokiQueries)
	}
	for i, want := range []struct {
		cluster    string
		title      string
		otherTitle string
		total      string
	}{
		{cluster: "production", title: "prod incident", otherTitle: "dev incident", total: "Всего: <b>2</b>"},
		{cluster: "dev", title: "dev incident", otherTitle: "prod incident", total: "Всего: <b>7</b>"},
	} {
		msg := tgHTML[i]
		if !strings.Contains(msg, "Сводка · "+want.cluster) || !strings.Contains(msg, want.title) || !strings.Contains(msg, want.total) {
			t.Fatalf("message %d not scoped to %s:\n%s", i, want.cluster, msg)
		}
		if strings.Contains(msg, want.otherTitle) {
			t.Fatalf("message %d leaked another cluster incident:\n%s", i, msg)
		}
	}
}

func TestDigestExploreLinkTargetsLogs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data":   map[string]any{"resultType": "vector", "result": []any{}},
		})
	}))
	defer srv.Close()

	loki := clients.NewLokiClient(srv.URL, "", "loki", "", 2*time.Second)
	summary := Collect(context.Background(), config.Default(), loki, model.Report{}, "production", time.Unix(1794419200, 0).UTC())
	if summary.ExploreURL == "" {
		t.Fatal("expected an Explore URL")
	}
	u, err := url.Parse(summary.ExploreURL)
	if err != nil {
		t.Fatal(err)
	}
	var pane struct {
		A struct {
			Queries []struct {
				Expr string `json:"expr"`
			} `json:"queries"`
		} `json:"a"`
	}
	if err := json.Unmarshal([]byte(u.Query().Get("panes")), &pane); err != nil {
		t.Fatal(err)
	}
	if len(pane.A.Queries) != 1 {
		t.Fatalf("unexpected queries: %+v", pane.A.Queries)
	}
	expr := pane.A.Queries[0].Expr
	if expr != `{cluster="production", level=~"(?i)error"}` {
		t.Fatalf("Explore expr = %q, want bare log selector", expr)
	}
	if strings.Contains(expr, "count_over_time") {
		t.Fatalf("Explore link must open logs, not the metric aggregate: %q", expr)
	}
}
