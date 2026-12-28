package notify

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestRenderFormatsAndWebhook(t *testing.T) {
	now := time.Unix(1794419200, 0).UTC()
	inc := model.Incident{
		ID:          "inc-1",
		Fingerprint: "fp1",
		Severity:    model.SeverityCritical,
		Category:    model.CategoryHelm,
		Cluster:     "production",
		Title:       "Flux HelmRepository not ready (app-charts)",
		Summary:     "OCI timeout (+1 correlated symptom(s))",
		RootCause: model.Finding{
			Remediation: "Check registry connectivity",
			Service:     "app-charts",
			Evidence: []model.Evidence{{
				Signal:  "loki",
				Samples: []string{"failed to login to registry"},
			}},
		},
		Impacted: []model.Finding{{
			Resource: "HelmRelease apps/auth-api",
			Summary:  "install retries exhausted",
		}},
		FirstSeen:    now,
		LastSeen:     now,
		ExploreLinks: []string{"https://grafana.example.com/explore"},
	}
	report := model.Report{
		GeneratedAt: now,
		DurationMs:  42,
		Clusters:    []string{"production"},
		Watchers:    []string{"helm"},
		Incidents:   []model.Incident{inc},
		Stats: model.ReportStats{
			TotalIncidents: 1,
			CriticalCount:  1,
		},
	}

	txt := RenderText(report)
	if !strings.Contains(txt, "[CRITICAL]") || !strings.Contains(txt, "HelmRelease apps/auth-api") {
		t.Fatalf("unexpected text output:\n%s", txt)
	}
	md := RenderMarkdown(report)
	if !strings.Contains(md, "## Endministator") || !strings.Contains(md, "[Open in Grafana Explore]") {
		t.Fatalf("unexpected markdown output:\n%s", md)
	}
	js, err := RenderJSON(report)
	if err != nil || !json.Valid(js) {
		t.Fatalf("invalid json output: err=%v", err)
	}

	var gotThread, gotChat string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotThread = r.Header.Get("X-THREAD-ID")
		gotChat = r.Header.Get("X-CHAT-ID")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	err = SendWebhook(context.Background(), config.NotifyConfig{
		WebhookURL:       srv.URL,
		TelegramThreadID: "4",
		TelegramChatID:   "-100123",
	}, report, []model.Incident{inc})
	if err != nil {
		t.Fatalf("SendWebhook: %v", err)
	}
	if gotThread != "4" || gotChat != "-100123" || gotBody["source"] != "endministator" {
		t.Fatalf("unexpected webhook headers/body: thread=%q chat=%q body=%+v", gotThread, gotChat, gotBody)
	}
}

func TestRenderTelegramHTMLAndEscaping(t *testing.T) {
	now := time.Unix(1794419200, 0).UTC()
	rep := model.Report{
		GeneratedAt: now,
		DurationMs:  15,
		Clusters:    []string{"production"},
		Watchers:    []string{"helm"},
		AISummary:   "Ошибка <nil> в a -> b",
		Incidents: []model.Incident{{
			ID:       "inc-1",
			Severity: model.SeverityCritical,
			Category: model.CategoryHelm,
			Cluster:  "production",
			Title:    "Chart <bad> & broken",
			Summary:  "a -> b & c < d",
			RootCause: model.Finding{
				Remediation: "Check <pod>",
				Evidence:    []model.Evidence{{Signal: "loki", Samples: []string{"err <timeout> & eof"}}},
			},
			FirstSeen:    now,
			ExploreLinks: []string{"https://grafana.example.com/explore?a=1&b=2"},
		}},
		Stats: model.ReportStats{TotalIncidents: 1, CriticalCount: 1},
	}
	htmlOut := RenderTelegramReport(rep)
	if !strings.Contains(htmlOut, "Chart &lt;bad&gt; &amp; broken") || !strings.Contains(htmlOut, "Ошибка &lt;nil&gt; в a -&gt; b") {
		t.Fatalf("expected HTML-escaped output, got:\n%s", htmlOut)
	}
	alertOut := RenderTelegramAlerts(rep, rep.Incidents)
	if !strings.Contains(alertOut, "Новые/активные алерты (1)") {
		t.Fatalf("unexpected alert HTML:\n%s", alertOut)
	}
}

func TestRenderTelegramAlertsPreservesFullSamplesAndFiveIncidents(t *testing.T) {
	now := time.Unix(1794419200, 0).UTC()
	sample280 := strings.Repeat("err_conn_timeout ", 16) + "END_SAMPLE"
	llm450 := strings.Repeat("Первопричина подтверждена в Loki и Tempo. ", 10) + "КОНЕЦ_RCA"
	var incidents []model.Incident
	for i := 1; i <= 5; i++ {
		incidents = append(incidents, model.Incident{
			ID:          "inc-" + string(rune('0'+i)),
			Severity:    model.SeverityWarning,
			Category:    model.CategoryDegradation,
			Cluster:     "production",
			Title:       "Alert #" + string(rune('0'+i)),
			Summary:     "Summary",
			LLMAnalysis: llm450,
			RootCause: model.Finding{
				Evidence: []model.Evidence{{Signal: "loki", Samples: []string{sample280}}},
			},
			FirstSeen:    now,
			ExploreLinks: []string{"https://grafana.example.com/explore?schemaVersion=1&panes=" + strings.Repeat("x", 1200)},
		})
	}
	rep := model.Report{
		GeneratedAt: now,
		Clusters:    []string{"production", "dev"},
		AISummary:   "Полный итог по обоим кластерам.",
		Incidents:   incidents,
	}
	out := RenderTelegramAlerts(rep, incidents)
	if !strings.Contains(out, "Новые/активные алерты (5)") || !strings.Contains(out, "Alert #5") {
		t.Fatalf("expected all 5 alerts rendered, got:\n%s", out)
	}
	if !strings.Contains(out, "END_SAMPLE") || !strings.Contains(out, "КОНЕЦ_RCA") {
		t.Fatalf("expected 280-char sample and 450-char LLMAnalysis unclipped, got:\n%s", out)
	}
}

func TestCheckStatusesControlHealthSummary(t *testing.T) {
	cases := []struct {
		name    string
		states  []string
		healthy bool
	}{
		{name: "legacy report", healthy: true},
		{name: "healthy", states: []string{"healthy"}, healthy: true},
		{name: "firing", states: []string{"healthy", "firing"}},
		{name: "unknown", states: []string{"healthy", "unknown"}},
		{name: "unrecognized", states: []string{""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var checks []model.CheckStatus
			for _, state := range tc.states {
				checks = append(checks, model.CheckStatus{State: state})
			}
			if got := checksHealthy(checks); got != tc.healthy {
				t.Fatalf("checksHealthy(%v) = %t, want %t", tc.states, got, tc.healthy)
			}
		})
	}
}

func TestRenderCheckStatusAndShadow(t *testing.T) {
	for _, state := range []string{"healthy", "firing", "unknown"} {
		t.Run(state, func(t *testing.T) {
			report := model.Report{
				Checks: []model.CheckStatus{{
					Watcher:   "applications",
					Cluster:   "production",
					Namespace: "apps",
					Service:   "api-gateway",
					State:     state,
					Reason:    "sample <missing> & unavailable",
					Shadow:    true,
				}},
			}
			renderers := map[string]func(model.Report) string{
				"text":     RenderText,
				"markdown": RenderMarkdown,
				"telegram": RenderTelegramReport,
			}
			for name, render := range renderers {
				got := render(report)
				for _, field := range []string{state, "applications", "production/apps/api-gateway", "shadow=true"} {
					if !strings.Contains(got, field) {
						t.Errorf("%s output omits check field %q: %s", name, field, got)
					}
				}
				if name == "telegram" && (!strings.Contains(got, "sample &lt;missing&gt; &amp; unavailable") || strings.Contains(got, "sample <missing>")) {
					t.Errorf("Telegram check reason is not HTML-escaped: %s", got)
				}
			}
		})
	}
}
