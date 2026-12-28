package clients

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestAnalyzeDigestSendsErrorTextsWithRedaction(t *testing.T) {
	var prompt string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, msg := range req.Messages {
			if msg.Role == "user" {
				prompt = msg.Content
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"digest","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"Проблема в api-gateway; проверьте downstream."}}]}`))
	}))
	defer srv.Close()

	cli := NewOpenRouterClient("sk-test", srv.URL, "", 5*time.Second, 512, false)
	report := model.Report{
		GeneratedAt: time.Unix(1794419200, 0).UTC(),
		Clusters:    []string{"production"},
		Stats:       model.ReportStats{TotalIncidents: 1, CriticalCount: 1, TotalFindings: 1},
		Incidents: []model.Incident{{
			Fingerprint: "inc",
			Severity:    model.SeverityCritical,
			Category:    model.CategoryApplication,
			Cluster:     "production",
			Title:       "api-gateway errors",
			Summary:     "Ошибки соединения с downstream",
		}},
	}
	groups := []DigestLogGroup{{Namespace: "apps", Service: "api-gateway", Count: 14}}
	samples := []DigestLogSample{{
		Timestamp: time.Unix(1794419200, 0).UTC(),
		Namespace: "apps",
		Service:   "api-gateway",
		Line:      `ERROR dial tcp: connection refused token=supersecret email=user@example.org`,
	}}

	got, err := cli.AnalyzeDigest(context.Background(), report, "production", time.Hour, 14, groups, samples, "")
	if err != nil {
		t.Fatalf("AnalyzeDigest: %v", err)
	}
	if !strings.Contains(got, "api-gateway") {
		t.Fatalf("unexpected response: %q", got)
	}
	for _, want := range []string{"production", "api-gateway", "connection refused", "Тексты ошибок Loki"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt missing %q:\n%s", want, prompt)
		}
	}
	for _, secret := range []string{"supersecret", "user@example.org"} {
		if strings.Contains(prompt, secret) {
			t.Fatalf("sensitive value %q was not redacted:\n%s", secret, prompt)
		}
	}
	if !strings.Contains(prompt, "[REDACTED]") {
		t.Fatalf("redaction marker missing:\n%s", prompt)
	}
}

func TestBuildDigestPromptReportsSampleFailure(t *testing.T) {
	prompt := buildDigestPrompt(model.Report{GeneratedAt: time.Unix(1794419200, 0).UTC()}, "dev", time.Hour, 0, nil, nil, "loki sample query failed")
	if !strings.Contains(prompt, "Не удалось получить тексты ошибок Loki") || !strings.Contains(prompt, "loki sample query failed") {
		t.Fatalf("sample failure not visible to the model:\n%s", prompt)
	}
}
