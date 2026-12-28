package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/config"
)

func TestEngineRunOnceEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			q := r.URL.Query().Get("query")
			switch q {
			case "gotk_resource_info":
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[
					{"metric":{"cluster":"production","customresource_kind":"HelmRepository","exported_namespace":"apps","name":"app-charts","ready":"False"},"value":[1794419200,"1"]},
					{"metric":{"cluster":"production","customresource_kind":"HelmRelease","exported_namespace":"apps","name":"auth-api","chart_name":"service","chart_source_name":"app-charts","ready":"False"},"value":[1794419200,"1"]}
				]}}`))
			default:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			}
		case "/api/datasources/proxy/uid/prom/api/v1/query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/api/datasources/proxy/uid/loki/loki/api/v1/query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		case "/api/datasources/proxy/uid/loki/loki/api/v1/query_range":
			// The HelmRepository root cause has an explicit failure in the
			// flux-system logs; the HelmRelease has none and is held as warning.
			if strings.Contains(r.URL.Query().Get("query"), `namespace="flux-system"`) {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"source-controller"},"values":[["1794419148616545161","{\"level\":\"error\",\"name\":\"app-charts\",\"error\":\"failed to fetch index.yaml: 401 Unauthorized\"}"]]}]}}`))
			} else {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[]}}`))
			}
		case "/api/annotations":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":1}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Token = "tok"
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Grafana.Datasources.LokiUID = "loki"
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Helm.CheckUpstream = false
	cfg.Notify.GrafanaAnnotateIncident = true

	arsenal := BuildArsenal(cfg)
	eng, err := New(cfg, arsenal, nil)
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	report, notified := eng.RunOnce(context.Background(), time.Unix(1794419200, 0), true)
	if len(report.Errors) != 0 {
		t.Fatalf("unexpected report errors: %+v", report.Errors)
	}
	if report.Stats.TotalFindings != 2 || report.Stats.TotalIncidents != 1 || len(notified) != 1 {
		t.Fatalf("expected 2 findings collapsed into 1 incident & 1 notification, got stats=%+v notified=%d", report.Stats, len(notified))
	}

	// Second run immediately inside cooldown should suppress re-notification.
	_, notified2 := eng.RunOnce(context.Background(), time.Unix(1794419260, 0), true)
	if len(notified2) != 0 {
		t.Fatalf("expected 0 notifier during cooldown, got %d", len(notified2))
	}
}

func TestEngineWithOpenRouterIncidentEnrichment(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[
				{"metric":{"cluster":"production","customresource_kind":"HelmRepository","exported_namespace":"apps","name":"app-charts","ready":"False"},"value":[1794419200,"1"]}
			]}}`))
		case "/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"id": "gen-test",
				"choices": [{"message": {"role": "assistant", "content": "- Упал HelmRepository app-charts\n- Сбои при синхронизации чартов\n- Проверить OCI registry"}}]
			}`))
		default:
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Agent.Clusters = []string{"production"}
	cfg.Helm.CheckUpstream = false
	cfg.OpenRouter.Enabled = true
	cfg.OpenRouter.BaseURL = srv.URL
	cfg.OpenRouter.APIKey = "sk-test"
	cfg.OpenRouter.Model = "openrouter/free"

	arsenal := BuildArsenal(cfg)
	eng, err := New(cfg, arsenal, []string{"helm"})
	if err != nil {
		t.Fatal(err)
	}
	report, _ := eng.RunOnce(context.Background(), time.Unix(1794419200, 0), false)
	if len(report.Incidents) == 0 {
		t.Fatal("expected at least 1 incident")
	}
	if report.AISummary == "" {
		t.Fatalf("expected non-empty AISummary on report, errors=%+v", report.Errors)
	}
}

func TestEngineSuppressesSpamOnMetricFluctuationAndSkipsLLMWhenQuiet(t *testing.T) {
	var tick int
	var llmCalls int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/prom/api/v1/query":
			q := r.URL.Query().Get("query")
			switch {
			case strings.Contains(q, "rpc_response_status_code"):
				val := "24.6"
				if tick == 1 {
					val = "14.0"
				}
				_, _ = w.Write([]byte(fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","job":"offer-reviews"},"value":[1794419200,"%s"]}]}}`, val)))
			case strings.Contains(q, "kube_pod_container_status_waiting_reason"):
				pod, reason := "authorization-6469955f5b-fhx7b", "ImagePullBackOff"
				if tick == 1 {
					pod, reason = "authorization-6469955f5b-mqng4", "ErrImagePull"
				}
				_, _ = w.Write([]byte(fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","namespace":"apps","pod":"%s","container":"authorization","reason":"%s"},"value":[1794419200,"1"]}]}}`, pod, reason)))
			case strings.Contains(q, "kube_pod_status_phase"):
				pod := "authorization-6469955f5b-fhx7b"
				if tick == 1 {
					pod = "authorization-6469955f5b-mqng4"
				}
				_, _ = w.Write([]byte(fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","namespace":"apps","pod":"%s","phase":"Pending"},"value":[1794419200,"1"]}]}}`, pod)))
			case strings.Contains(q, "kube_deployment_spec_replicas"):
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"production","namespace":"apps","deployment":"authorization"},"value":[1794419200,"1"]}]}}`))
			default:
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			}
		case "/chat/completions":
			llmCalls++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"gen","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{\"summary\":\"Сводка\",\"incidents\":{}}"}}]}`))
		default:
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.Grafana.URL = srv.URL
	cfg.Grafana.Datasources.PrometheusUID = "prom"
	cfg.Agent.Clusters = []string{"production"}
	cfg.Agent.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Notify.WebhookURL = srv.URL + "/webhook"
	cfg.Degradation.EnrichWithTraces = false
	cfg.Degradation.EnrichWithProfiles = false
	cfg.OpenRouter.Enabled = true
	cfg.OpenRouter.BaseURL = srv.URL
	cfg.OpenRouter.APIKey = "sk-test"

	arsenal := BuildArsenal(cfg)
	eng, err := New(cfg, arsenal, []string{"degradation"})
	if err != nil {
		t.Fatal(err)
	}

	// Tick 0: Pending + Deployment unavailable collapse into authorization ImagePullBackOff -> 2 incidents (reviews-api + authorization).
	tick = 0
	rep1, notified1 := eng.RunOnce(context.Background(), time.Unix(1794419200, 0), true)
	if len(rep1.Incidents) != 2 || len(notified1) != 2 {
		t.Fatalf("tick 0 expected 2 correlated incidents & 2 notifier, got incidents=%d notified=%d", len(rep1.Incidents), len(notified1))
	}
	if llmCalls != 1 {
		t.Fatalf("expected 1 LLM call on initial alert tick, got %d", llmCalls)
	}

	// Tick 1 (2m later): reviews-api changes 24.6%->14.0%, authorization rolls to new pod & flips ErrImagePull -> 0 notifier & 0 LLM calls!
	tick = 1
	_, notified2 := eng.RunOnce(context.Background(), time.Unix(1794419320, 0), true)
	if len(notified2) != 0 {
		t.Fatalf("expected 0 notifier during cooldown despite value/pod changes, got %d: %+v", len(notified2), notified2)
	}
	if llmCalls != 1 {
		t.Fatalf("expected LLM skipped on quiet cooldown tick, total calls=%d", llmCalls)
	}
}
