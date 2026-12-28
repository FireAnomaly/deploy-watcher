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

func TestOpenRouterClientBatchAnalyzeReportAndCustomBaseURL(t *testing.T) {
	var calls int
	var gotAuth string
	var gotModel string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		gotAuth = r.Header.Get("Authorization")
		var payload struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
		gotModel = payload.Model

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "gen-batch",
			"choices": []map[string]any{{
				"message": map[string]any{
					"role":    "assistant",
					"content": "```json\n{\"summary\":\"Основные проблемы: OCI-реестр недоступен из prod и коннекты Kafka в dev.\",\"incidents\":{\"inc-1\":\"Проверить firewall до registry.example.com.\"}}\n```",
				},
			}},
		})
	}))
	defer srv.Close()

	cli := NewOpenRouterClient("sk-or-v1-secret", srv.URL, "", 5*time.Second, 512, false)
	if cli.Model() != "openrouter/free" {
		t.Fatalf("Model = %q, want openrouter/free", cli.Model())
	}

	incidents := []model.Incident{
		{
			ID:       "inc-1",
			Title:    "Flux HelmRepository not ready (app-charts)",
			Severity: model.SeverityCritical,
			Category: model.CategoryHelm,
			Cluster:  "production",
			Summary:  "Client.Timeout exceeded",
		},
		{
			ID:       "inc-info",
			Title:    "Pinned chart",
			Severity: model.SeverityInfo,
		},
	}

	summary, perInc, err := cli.AnalyzeReport(context.Background(), incidents)
	if err != nil {
		t.Fatalf("AnalyzeReport: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected exactly 1 batched LLM call, got %d", calls)
	}
	if gotAuth != "Bearer sk-or-v1-secret" || gotModel != "openrouter/free" {
		t.Fatalf("unexpected auth/model: auth=%q model=%q", gotAuth, gotModel)
	}
	if !strings.Contains(summary, "OCI-реестр недоступен") || perInc["inc-1"] != "Проверить firewall до registry.example.com." {
		t.Fatalf("unexpected parsed result: summary=%q perInc=%+v", summary, perInc)
	}
}

func TestOpenRouterClientExtractsArrayContentAndReasoningFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id": "gen-reason",
			"choices": [{
				"message": {
					"role": "assistant",
					"content": null,
					"reasoning": "Пул БД исчерпан из-за долгих транзакций."
				}
			}]
		}`))
	}))
	defer srv.Close()

	cli := NewOpenRouterClient("sk-test", srv.URL, "openrouter/free", 5*time.Second, 512, false)
	got, err := cli.AnalyzeIncident(context.Background(), model.Incident{Title: "DB pool wait"})
	if err != nil {
		t.Fatalf("AnalyzeIncident reasoning fallback failed: %v", err)
	}
	if !strings.Contains(got, "Пул БД исчерпан") {
		t.Fatalf("got %q", got)
	}
}

func TestOpenRouterClientRetriesOnLengthAndRecoversPartialJSON(t *testing.T) {
	var calls int
	var seenMaxTokens []int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var payload struct {
			MaxTokens int64 `json:"max_tokens"`
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
		seenMaxTokens = append(seenMaxTokens, payload.MaxTokens)

		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "gen-1",
				"choices": []map[string]any{{
					"finish_reason": "length",
					"message": map[string]any{
						"role":    "assistant",
						"content": "{\n  \"summary\": \"Корневые причины связаны с нехваткой места, а в production используются у",
					},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "gen-2",
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message": map[string]any{
					"role":    "assistant",
					"content": "{\"summary\":\"Полный разбор по кластерам завершён.\",\"incidents\":{\"inc-1\":\"Проверить PVC и OCI.\"}}",
				},
			}},
		})
	}))
	defer srv.Close()

	cli := NewOpenRouterClient("sk-test", srv.URL, "openrouter/free", 5*time.Second, 2048, false)
	summary, perInc, err := cli.AnalyzeReport(context.Background(), []model.Incident{{
		ID:       "inc-1",
		Title:    "gRPC errors",
		Severity: model.SeverityCritical,
		Cluster:  "production",
	}})
	if err != nil {
		t.Fatalf("AnalyzeReport: %v", err)
	}
	if calls != 2 || len(seenMaxTokens) != 2 || seenMaxTokens[1] < 8192 {
		t.Fatalf("expected length retry with bumped max_tokens >= 8192, calls=%d tokens=%v", calls, seenMaxTokens)
	}
	if summary != "Полный разбор по кластерам завершён." || perInc["inc-1"] != "Проверить PVC и OCI." {
		t.Fatalf("unexpected retry output: summary=%q perInc=%+v", summary, perInc)
	}

	// Verify partial JSON recovery never leaks raw JSON braces or key names.
	partialSummary, partialInc := parseBatchResponse("```json\n{\n  \"summary\": \"Нехватка диска в prod и dev, а в production используются у")
	if strings.Contains(partialSummary, "{") || strings.Contains(partialSummary, "\"summary\"") || strings.HasSuffix(partialSummary, " у") {
		t.Fatalf("leaked raw or broken JSON summary: %q", partialSummary)
	}
	if !strings.Contains(partialSummary, "Нехватка диска в prod и dev") || partialInc != nil {
		t.Fatalf("unexpected partial recovery: summary=%q inc=%+v", partialSummary, partialInc)
	}

	// Verify completed summary + truncated incidents recovers complete summary and valid incident entries.
	partialSummary2, partialInc2 := parseBatchResponse("{\"summary\":\"Готовая сводка без обрыва.\",\"incidents\":{\"inc-1\":\"Действие 1.\",\"inc-2\":\"Незавершенн")
	if partialSummary2 != "Готовая сводка без обрыва." || partialInc2["inc-1"] != "Действие 1." || len(partialInc2) != 1 {
		t.Fatalf("unexpected partial incidents recovery: summary=%q inc=%+v", partialSummary2, partialInc2)
	}
}

func TestOpenRouterPrivacyAcrossAllPromptPaths(t *testing.T) {
	for _, includeSamples := range []bool{false, true} {
		for _, path := range []string{"report", "incident", "question"} {
			name := path + "/samples-disabled"
			if includeSamples {
				name = path + "/samples-enabled"
			}
			t.Run(name, func(t *testing.T) {
				prompts := make(chan string, 1)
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
							prompts <- msg.Content
						}
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"id":"privacy","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{\"summary\":\"Готово.\",\"incidents\":{}}"}}]}`))
				}))
				defer srv.Close()
				inc := model.Incident{
					ID: "incident-one", Severity: model.SeverityCritical,
					Title:   "Database unavailable token=titleSecret",
					Summary: `password=summarySecret email=person@example.org remote=192.168.7.8`,
					Cluster: "production",
					RootCause: model.Finding{
						Service: "db", Resource: "https://dbuser:dbpassword@db.internal",
						Remediation: "Authorization: Bearer remediationSecret",
					},
					Impacted: []model.Finding{{Summary: "api_key=impactSecret"}},
				}
				for _, signal := range []string{"loki", "prometheus", "tempo", "pyroscope", "helm_repo", "oci_registry", "gitops", "grafana"} {
					inc.RootCause.Evidence = append(inc.RootCause.Evidence, model.Evidence{
						Signal:  signal,
						Samples: []string{"sample-marker-" + signal + ` password=sampleSecret email=sample@example.net`},
					})
				}
				// Watchers may embed raw samples outside Evidence, including across
				// the batch summary's truncation boundary.
				copiedSample := strings.Repeat("raw-sample-copy-", 40)
				inc.RootCause.Evidence = append(inc.RootCause.Evidence, model.Evidence{
					Signal: "loki", Samples: []string{copiedSample},
				})
				inc.Title += " " + copiedSample
				inc.Summary += " " + copiedSample
				inc.RootCause.Service += " " + copiedSample
				inc.RootCause.Resource += " " + copiedSample
				inc.RootCause.Remediation += " " + copiedSample
				inc.Impacted[0].Summary += " " + copiedSample
				inc.Impacted[0].Resource += " " + copiedSample
				impactedSample := "impacted-sample-copy"
				inc.Impacted[0].Evidence = []model.Evidence{{Signal: "tempo", Samples: []string{impactedSample}}}
				inc.Summary += " " + impactedSample
				inc.Impacted[0].Summary += " " + impactedSample
				cli := NewOpenRouterClient("sk-local-test", srv.URL, "", time.Second, 512, includeSamples)
				var err error
				switch path {
				case "report":
					_, _, err = cli.AnalyzeReport(context.Background(), []model.Incident{inc})
				case "incident":
					_, err = cli.AnalyzeIncident(context.Background(), inc)
				case "question":
					_, err = cli.AskQuestion(context.Background(),
						"Help token=questionSecret phone=+7 (999) 123-45-67 "+copiedSample+" "+impactedSample,
						model.Report{Clusters: []string{"production"}, Incidents: []model.Incident{inc}})
				}
				if err != nil {
					t.Fatal(err)
				}
				var prompt string
				select {
				case prompt = <-prompts:
				case <-time.After(time.Second):
					t.Fatal("no prompt captured")
				}
				for _, secret := range []string{
					"titleSecret", "summarySecret", "person@example.org", "192.168.7.8",
					"dbuser", "dbpassword", "remediationSecret", "impactSecret",
					"sampleSecret", "sample@example.net", "questionSecret", "999",
				} {
					if strings.Contains(prompt, secret) {
						t.Errorf("unredacted sensitive value in %s prompt", path)
					}
				}
				for _, ev := range inc.RootCause.Evidence {
					if got := strings.Contains(prompt, "sample-marker-"+ev.Signal); got != includeSamples {
						t.Errorf("samples opt-in ignored for signal %s: present=%v", ev.Signal, got)
					}
				}
				if !includeSamples && (strings.Contains(prompt, "raw-sample-copy-") || strings.Contains(prompt, impactedSample)) {
					t.Fatal("raw evidence sample copied into export context bypassed samples opt-in")
				}
				if !strings.Contains(prompt, "[REDACTED]") || !strings.Contains(prompt, "production") {
					t.Fatal("redaction must preserve useful nonsensitive context")
				}
				// Prompt construction must not mutate the source telemetry.
				if inc.RootCause.Evidence[0].Samples[0] != "sample-marker-loki password=sampleSecret email=sample@example.net" {
					t.Fatal("source telemetry was mutated")
				}
			})
		}
	}
}

func TestRedactLLMContextCommonCredentialsAndPII(t *testing.T) {
	for _, input := range []string{
		`{"password":"secret words"}`,
		`client_secret='secret words'`,
		`Authorization: Bearer abcdef1234`,
		`Authorization: Basic dXNlcjpwYXNz`,
		`https://user:password@service.internal/api`,
		`sk-or-v1-secretkey glsa_abcdef ghp_abcdef AKIAABCDEFGHIJKLMNOP`,
		`eyJheader.eyJpayload.signature`,
		`person@example.org 10.20.30.40 +7 (999) 123-45-67`,
		"-----BEGIN RSA PRIVATE KEY-----\nsecret\n-----END RSA PRIVATE KEY-----",
	} {
		got := RedactTelemetry(input)
		if strings.Contains(got, "secret") || strings.Contains(got, "abcdef") ||
			strings.Contains(got, "password") || strings.Contains(got, "person@") ||
			strings.Contains(got, "10.20") || strings.Contains(got, "999") ||
			strings.Contains(got, "signature") || strings.Contains(got, "dXNlcj") ||
			strings.Contains(got, "AKIA") {
			t.Errorf("sensitive value was not redacted (case %q)", strings.Split(input, " ")[0])
		}
		if !strings.Contains(got, "[REDACTED]") {
			t.Error("expected redaction marker")
		}
	}
}

func TestRedactLLMContextPreservesTelemetryDatesAndNumbers(t *testing.T) {
	input := "2026-11-13T10:20:30Z ts=1794419200 request_id=123456789012345678 latency_ms=12345 bytes=9876543210"
	if got := RedactTelemetry(input); got != input {
		t.Fatalf("redaction removed diagnostic context: %q", got)
	}
	for _, phone := range []string{"+7 (999) 123-45-67", "+12025550123", "(999) 123-45-67"} {
		if got := RedactTelemetry(phone); got != "[REDACTED]" {
			t.Errorf("phone number was not redacted: %q", got)
		}
	}
}

func TestOpenRouterHTTPRefererDefaultAndOverride(t *testing.T) {
	def := NewOpenRouterClient("sk-test", "https://example.invalid/v1", "", 5*time.Second, 256, false)
	if def.HTTPReferer() != DefaultOpenRouterHTTPReferer {
		t.Fatalf("default referer = %q, want %q", def.HTTPReferer(), DefaultOpenRouterHTTPReferer)
	}
	custom := NewOpenRouterClientWithReferer("sk-test", "https://example.invalid/v1", "", " https://example.org/app ", 5*time.Second, 256, false)
	if custom.HTTPReferer() != "https://example.org/app" {
		t.Fatalf("custom referer = %q, want https://example.org/app", custom.HTTPReferer())
	}
}
