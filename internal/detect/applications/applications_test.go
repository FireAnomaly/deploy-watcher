package applications

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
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

var scanTime = time.Unix(1794560400, 0).UTC()

type sourceFixture struct {
	mu    sync.Mutex
	lines []string
	// nil means a fresh successful-observation timestamp, empty means absent.
	telemetry []string
	lokiFail  bool
	promFail  bool
	malformed bool
	queries   []string
	limits    []int
	starts    []string
	ends      []string
}

func testWatcher(t *testing.T) (*Watcher, *sourceFixture) {
	t.Helper()
	fixture := &sourceFixture{}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		switch req.URL.Path {
		case "/loki/api/v1/query_range":
			fixture.queries = append(fixture.queries, req.URL.Query().Get("query"))
			limit, _ := strconv.Atoi(req.URL.Query().Get("limit"))
			fixture.limits = append(fixture.limits, limit)
			fixture.starts = append(fixture.starts, req.URL.Query().Get("start"))
			fixture.ends = append(fixture.ends, req.URL.Query().Get("end"))
			if fixture.lokiFail {
				http.Error(rw, "upstream token=do-not-export alice@example.org 192.0.2.8", http.StatusServiceUnavailable)
				return
			}
			if fixture.malformed {
				_, _ = rw.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{},"values":[["not-a-timestamp","secret log"]]}]}}`))
				return
			}
			values := make([][2]string, 0, len(fixture.lines))
			for i, line := range fixture.lines {
				if i >= limit {
					break
				}
				values = append(values, [2]string{strconv.FormatInt(scanTime.UnixNano()+int64(i), 10), line})
			}
			result := []any{}
			if len(values) > 0 {
				result = append(result, map[string]any{"stream": map[string]string{"level": "ERROR", "pod": "ignored-pod"}, "values": values})
			}
			_ = json.NewEncoder(rw).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": result}})
		case "/api/v1/query":
			if fixture.promFail {
				http.Error(rw, "upstream password=do-not-export", http.StatusServiceUnavailable)
				return
			}
			values := fixture.telemetry
			if values == nil {
				at, _ := strconv.ParseFloat(req.URL.Query().Get("time"), 64)
				values = []string{strconv.FormatFloat(at-10, 'f', 3, 64)}
			}
			result := []any{}
			for _, value := range values {
				result = append(result, map[string]any{"metric": map[string]string{}, "value": [2]any{scanTime.Unix(), value}})
			}
			_ = json.NewEncoder(rw).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
		default:
			http.NotFound(rw, req)
		}
	}))
	t.Cleanup(server.Close)
	cfg := config.Default()
	cfg.Agent.Interval = config.Duration{Duration: time.Minute}
	cfg.Applications = config.ApplicationsConfig{Enabled: true, Shadow: true, Window: config.Duration{Duration: 10 * time.Minute}, MaxEntries: 100, HistoryRetention: config.Duration{Duration: 7 * 24 * time.Hour}, Services: []config.ApplicationService{{Cluster: "production", Namespace: "apps", Name: "api-gateway", MinCount: 3, For: config.Duration{Duration: 2 * time.Minute}, Telemetry: []config.ApplicationTelemetry{{Name: "successful ingest", Query: `min(last_successful_log_ingest_seconds{service="api-gateway"})`, MaxAge: config.Duration{Duration: time.Minute}}}}}}
	arsenal := detect.Arsenal{Loki: clients.NewLokiClient(server.URL, server.URL, "loki", "", time.Second), Prometheus: clients.NewPrometheusClient(server.URL, server.URL, "prom", "", time.Second)}
	return New(cfg, arsenal, &correlator.StateStore{}), fixture
}

func (s *sourceFixture) update(fn func()) { s.mu.Lock(); defer s.mu.Unlock(); fn() }

func runComplete(t *testing.T, w *Watcher, now time.Time) []model.Finding {
	t.Helper()
	findings, errors := w.Run(context.Background(), now)
	if len(errors) > 0 {
		t.Fatalf("unexpected source errors: %+v", errors)
	}
	return findings
}

func singleFinding(t *testing.T, findings []model.Finding, severity model.Severity) model.Finding {
	t.Helper()
	if len(findings) != 1 {
		t.Fatalf("got %d findings, want one: %+v", len(findings), findings)
	}
	if findings[0].Severity != severity {
		t.Fatalf("severity = %s, want %s: %+v", findings[0].Severity, severity, findings[0])
	}
	return findings[0]
}

func bffLog(trace, query string) string {
	return fmt.Sprintf(`{"level":"ERROR","time":1794560400000,"service.name":"api-gateway","service.version":"v1.2.3","http.method":"GET","http.path":"/api/v1/reviews","http.query":%q,"http.status_code":500,"error":"5 NOT_FOUND: Offer not found","trace_id":%q,"pod":%q}`, query, trace, "api-gateway-"+trace)
}

func TestObservedBFFErrorsGroupAndUseScopedQuery(t *testing.T) {
	w, source := testWatcher(t)
	source.update(func() {
		source.lines = []string{bffLog("11111111111111111111111111111111", "offerId=100&token=secret-a"), bffLog("22222222222222222222222222222222", "offerId=200&token=secret-b"), bffLog("33333333333333333333333333333333", "offerId=300&token=secret-c")}
	})
	f := singleFinding(t, runComplete(t, w, scanTime), model.SeverityWarning)
	d := f.Evidence[0].Details
	if d["count"] != "3" || d["error_type"] != "not_found" || d["http_route"] != "/api/v1/reviews" || d["http_status"] != "500" || d["new"] != "true" {
		t.Fatalf("wrong grouped evidence: %+v", d)
	}
	if !strings.Contains(d["trace_ids"], "33333333333333333333333333333333") || !strings.Contains(f.Evidence[0].URL, "/explore?") {
		t.Fatalf("missing safe traces or Loki link: %+v", f.Evidence)
	}
	if w.Statuses()[0].State != "firing" || !w.Statuses()[0].Shadow {
		t.Fatalf("unexpected status: %+v", w.Statuses())
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	want := `{cluster="production",namespace="apps",service_name="api-gateway",level=~"(?i)error|fatal|panic"}`
	if len(source.queries) != 1 || source.queries[0] != want || source.limits[0] != 101 {
		t.Fatalf("wrong Loki boundary: queries=%q limits=%v", source.queries, source.limits)
	}
	if source.starts[0] != strconv.FormatInt(scanTime.Add(-10*time.Minute).UnixNano(), 10) || source.ends[0] != strconv.FormatInt(scanTime.UnixNano(), 10) {
		t.Fatalf("wrong window: %v - %v", source.starts, source.ends)
	}
}

func TestErrorFormsAreNotFilteredByMessageOrContext(t *testing.T) {
	w, source := testWatcher(t)
	source.update(func() {
		source.lines = []string{`{"level":"eRrOr","msg":"database unavailable"}`, `{"level":"FATAL","error":"context canceled","http.status_code":500}`, "PANIC queue processing stopped"}
	})
	findings := runComplete(t, w, scanTime)
	if len(findings) != 3 {
		t.Fatalf("forms lost or merged: %+v", findings)
	}
	for _, f := range findings {
		if f.Severity != model.SeverityWarning || len(f.Evidence[0].Samples) == 0 {
			t.Fatalf("unexpected fallback finding: %+v", f)
		}
	}
	if len(w.state.ApplicationFamilies) != 3 {
		t.Fatal("context cancellation was implicitly excluded")
	}
}

func TestClassesRoutesAndGRPCMethodsStayDistinct(t *testing.T) {
	w, source := testWatcher(t)
	source.update(func() {
		source.lines = []string{
			`{"error":{"type":"ValidationError","code":"INVALID_ARGUMENT"},"http.method":"POST","http.path":"/api/v1/reviews","http.status_code":500}`,
			`{"error":{"type":"DatabaseError","code":"INVALID_ARGUMENT"},"http.method":"POST","http.path":"/api/v1/reviews","http.status_code":500}`,
			`{"error":{"type":"ValidationError","code":"INVALID_ARGUMENT"},"http.method":"POST","http.path":"/api/v1/offers","http.status_code":500}`,
			`{"error.type":"ValidationError","grpc.service":"reviews.Reviews","grpc.method":"Create"}`,
			`{"error.type":"ValidationError","grpc.service":"reviews.Reviews","grpc.method":"List"}`,
			`{"error.code":5,"http.path":"/api/v1/reviews"}`,
			`{"error.code":7,"http.path":"/api/v1/reviews"}`,
		}
	})
	findings := runComplete(t, w, scanTime)
	if len(findings) != 7 {
		t.Fatalf("different classes/routes/methods/codes merged: %+v", findings)
	}
}

func TestVariableIDsQueriesMetadataAndPlainLogsGroup(t *testing.T) {
	w, source := testWatcher(t)
	source.update(func() {
		source.lines = []string{
			`{"error.type":"ValidationError","error.message":"user 123 failed","http.path":"/api/v1/reviews/123?token=secret1","http.method":"GET","trace_id":"11111111111111111111111111111111","pod":"pod-a"}`,
			`{"error.type":"ValidationError","error.message":"user 456 failed","http.path":"/api/v1/reviews/456?token=secret2","http.method":"GET","trace_id":"22222222222222222222222222222222","pod":"pod-b"}`,
			`{"error.type":"ValidationError","error.message":"user 789 failed","http.path":"/api/v1/reviews/550e8400-e29b-41d4-a716-446655440000?token=secret3","http.method":"GET","trace_id":"33333333333333333333333333333333","pod":"pod-c"}`,
			`2026-11-13T09:00:00Z ERROR failed lookup 123 trace_id=11111111111111111111111111111111 pod=api-gateway-a /reviews/123?token=one`,
			`2026-11-13T09:01:00Z ERROR failed lookup 456 trace_id=22222222222222222222222222222222 pod=api-gateway-b /reviews/456?token=two`,
		}
	})
	findings := runComplete(t, w, scanTime)
	if len(findings) != 2 {
		t.Fatalf("variable identity split families: %+v", findings)
	}
	counts := map[string]bool{}
	for _, f := range findings {
		counts[f.Evidence[0].Details["count"]] = true
	}
	if !counts["2"] || !counts["3"] {
		t.Fatalf("wrong grouped counts: %+v", findings)
	}
}

func TestNoCredentialsPIIOrBodiesExportedOrPersisted(t *testing.T) {
	w, source := testWatcher(t)
	source.update(func() {
		source.lines = []string{
			`{"error.type":"password=type-secret","error.message":"request failed for alice@example.org user_id=private-user password=message-secret from 192.0.2.8 Authorization: Bearer bearer-secret","http.method":"GET","http.path":"/api/v1/users/private-user?token=query-secret","http.query":"token=query-secret","http.client_ip":"192.0.2.8","request.body":{"name":"Private Person","password":"body-secret"},"user_id":"private-user","trace_id":"not-a-safe-trace-id"}`,
			`ERROR request failed for alice@example.org user_id=private-user password=plain-secret 192.0.2.8`,
		}
	})
	findings := runComplete(t, w, scanTime)
	raw, err := json.Marshal(findings)
	if err != nil {
		t.Fatal(err)
	}
	history, err := json.Marshal(w.state.ApplicationFamilies)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"alice@example.org", "private-user", "type-secret", "message-secret", "bearer-secret", "query-secret", "body-secret", "plain-secret", "192.0.2.8", "Private Person", "not-a-safe-trace-id"} {
		if strings.Contains(string(raw), forbidden) || strings.Contains(string(history), forbidden) {
			t.Fatalf("exported sensitive data %q: %s / %s", forbidden, raw, history)
		}
	}
	for _, f := range findings {
		if f.Evidence[0].Query != "" || len(f.Evidence[0].Samples[0]) > 512 {
			t.Fatalf("unexpected raw or unbounded sample: %+v", f.Evidence)
		}
	}
	source.update(func() { source.lokiFail = true; source.promFail = true })
	_, errors := w.Run(context.Background(), scanTime.Add(time.Minute))
	raw, _ = json.Marshal(errors)
	if strings.Contains(string(raw), "do-not-export") || strings.Contains(string(raw), "alice@") {
		t.Fatalf("upstream response body leaked: %s", raw)
	}
}

func TestKnownThresholdQuietRecurrenceAndScanGap(t *testing.T) {
	w, source := testWatcher(t)
	line := bffLog("11111111111111111111111111111111", "offerId=100")
	setCount := func(count int) {
		source.update(func() {
			source.lines = nil
			for range count {
				source.lines = append(source.lines, line)
			}
		})
	}
	setCount(1)
	first := singleFinding(t, runComplete(t, w, scanTime), model.SeverityWarning)
	setCount(3)
	for minute, severity := range []model.Severity{model.SeverityInfo, model.SeverityInfo, model.SeverityWarning} {
		f := singleFinding(t, runComplete(t, w, scanTime.Add(time.Duration(minute+1)*time.Minute)), severity)
		if f.ID != first.ID || f.Evidence[0].Details["new"] != "false" {
			t.Fatalf("known family changed identity: %+v", f)
		}
	}
	setCount(2)
	singleFinding(t, runComplete(t, w, scanTime.Add(4*time.Minute)), model.SeverityInfo)
	if !w.state.ApplicationFamilies[first.Fingerprint].AboveSince.IsZero() {
		t.Fatal("below-threshold scan did not reset hold")
	}
	setCount(3)
	singleFinding(t, runComplete(t, w, scanTime.Add(5*time.Minute)), model.SeverityInfo)
	setCount(0)
	if findings := runComplete(t, w, scanTime.Add(6*time.Minute)); len(findings) != 0 || w.Statuses()[0].State != "healthy" {
		t.Fatalf("quiet scan not healthy: %+v %+v", findings, w.Statuses())
	}
	setCount(3)
	f := singleFinding(t, runComplete(t, w, scanTime.Add(7*time.Minute)), model.SeverityInfo)
	if f.ID != first.ID {
		t.Fatal("recurrence created a new family")
	}
	singleFinding(t, runComplete(t, w, scanTime.Add(8*time.Minute)), model.SeverityInfo)
	singleFinding(t, runComplete(t, w, scanTime.Add(9*time.Minute)), model.SeverityWarning)
	// A missed scan interval cannot contribute elapsed time to a sustained hold.
	singleFinding(t, runComplete(t, w, scanTime.Add(14*time.Minute)), model.SeverityInfo)
	if !w.state.ApplicationFamilies[first.Fingerprint].AboveSince.Equal(scanTime.Add(14 * time.Minute)) {
		t.Fatal("scan gap did not restart hold")
	}
}

func TestEmptyErrorsRequireIndependentFreshTelemetry(t *testing.T) {
	for _, tc := range []struct {
		name               string
		values             []string
		lokiFail, promFail bool
		want               string
	}{
		{name: "fresh", want: "healthy"},
		{name: "missing", values: []string{}, want: "unknown"},
		{name: "stale", values: []string{strconv.FormatInt(scanTime.Add(-2*time.Minute).Unix(), 10)}, want: "unknown"},
		{name: "future", values: []string{strconv.FormatInt(scanTime.Add(time.Second).Unix(), 10)}, want: "unknown"},
		{name: "nan", values: []string{"NaN"}, want: "unknown"},
		{name: "inf", values: []string{"+Inf"}, want: "unknown"},
		{name: "mixed", values: []string{strconv.FormatInt(scanTime.Unix(), 10), "NaN"}, want: "unknown"},
		{name: "one stale", values: []string{strconv.FormatInt(scanTime.Unix(), 10), strconv.FormatInt(scanTime.Add(-2*time.Minute).Unix(), 10)}, want: "unknown"},
		{name: "Loki unavailable", lokiFail: true, want: "unknown"},
		{name: "Prometheus unavailable", promFail: true, want: "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, source := testWatcher(t)
			source.update(func() { source.telemetry, source.lokiFail, source.promFail = tc.values, tc.lokiFail, tc.promFail })
			findings, errors := w.Run(context.Background(), scanTime)
			if len(findings) != 0 || len(w.Statuses()) != 1 || w.Statuses()[0].State != tc.want {
				t.Fatalf("state: findings=%+v checks=%+v", findings, w.Statuses())
			}
			if (len(errors) > 0) != (tc.want == "unknown") {
				t.Fatalf("unknown must produce watcher error: %+v", errors)
			}
		})
	}
}

func TestMissingClientsAreUnknownAndDisabledWatcherIsQuiet(t *testing.T) {
	for _, missing := range []string{"Loki", "Prometheus", "telemetry config"} {
		t.Run(missing, func(t *testing.T) {
			w, _ := testWatcher(t)
			switch missing {
			case "Loki":
				w.arsenal.Loki = nil
			case "Prometheus":
				w.arsenal.Prometheus = nil
			case "telemetry config":
				w.cfg.Applications.Services[0].Telemetry = nil
			}
			_, errors := w.Run(context.Background(), scanTime)
			if len(errors) == 0 || w.Statuses()[0].State != "unknown" {
				t.Fatalf("missing source reported healthy: %+v %+v", errors, w.Statuses())
			}
		})
	}
	w, _ := testWatcher(t)
	w.cfg.Applications.Enabled = false
	findings, errors := w.Run(context.Background(), scanTime)
	if len(findings) != 0 || len(errors) != 0 || len(w.Statuses()) != 0 {
		t.Fatal("disabled watcher was not quiet")
	}
}

func TestIncompleteScansDoNotSeedHistoryOrAdvanceThreshold(t *testing.T) {
	w, source := testWatcher(t)
	w.cfg.Applications.MaxEntries = 2
	line := bffLog("11111111111111111111111111111111", "offerId=100")
	source.update(func() { source.lines = []string{line, line, line} })
	findings, errors := w.Run(context.Background(), scanTime)
	if len(errors) == 0 || w.Statuses()[0].State != "unknown" || len(w.state.ApplicationFamilies) != 0 {
		t.Fatalf("truncated scan seeded history: %+v %+v", errors, w.state.ApplicationFamilies)
	}
	if len(findings) != 0 {
		t.Fatal("incomplete scan exported a family count")
	}
	w.cfg.Applications.MaxEntries = 10
	source.update(func() { source.lines = []string{line} })
	f := singleFinding(t, runComplete(t, w, scanTime.Add(time.Minute)), model.SeverityWarning)
	if f.Evidence[0].Details["new"] != "true" {
		t.Fatal("partial observation marked family known")
	}
	source.update(func() { source.lines = []string{line, line, line} })
	singleFinding(t, runComplete(t, w, scanTime.Add(2*time.Minute)), model.SeverityInfo)
	before := w.state.ApplicationFamilies[f.Fingerprint]
	w.cfg.Applications.MaxEntries = 2
	findings, errors = w.Run(context.Background(), scanTime.Add(3*time.Minute))
	after := w.state.ApplicationFamilies[f.Fingerprint]
	if len(findings) != 0 || len(errors) == 0 || !after.LastSeen.Equal(before.LastSeen) || !after.AboveSince.IsZero() {
		t.Fatalf("known truncated scan changed lifecycle: %+v %+v", findings, after)
	}
	w.cfg.Applications.MaxEntries = 10
	singleFinding(t, runComplete(t, w, scanTime.Add(4*time.Minute)), model.SeverityInfo)
	before = w.state.ApplicationFamilies[f.Fingerprint]
	source.update(func() { source.telemetry = []string{} })
	findings, errors = w.Run(context.Background(), scanTime.Add(5*time.Minute))
	after = w.state.ApplicationFamilies[f.Fingerprint]
	if len(findings) != 0 || len(errors) == 0 || !after.LastSeen.Equal(before.LastSeen) || !after.FirstSeen.Equal(before.FirstSeen) || !after.AboveSince.IsZero() {
		t.Fatalf("unknown advanced history/hold: before=%+v after=%+v errors=%+v", before, after, errors)
	}
	source.update(func() { source.telemetry = nil })
	singleFinding(t, runComplete(t, w, scanTime.Add(6*time.Minute)), model.SeverityInfo)
	source.update(func() { source.malformed = true })
	_, errors = w.Run(context.Background(), scanTime.Add(7*time.Minute))
	if len(errors) == 0 || w.Statuses()[0].State != "unknown" || !w.state.ApplicationFamilies[f.Fingerprint].AboveSince.IsZero() {
		t.Fatal("malformed Loki response was treated as complete")
	}
}

func TestHistorySurvivesRestartWithoutRawLogStorage(t *testing.T) {
	w, source := testWatcher(t)
	path := filepath.Join(t.TempDir(), "state.json")
	state, err := correlator.LoadState(path)
	if err != nil {
		t.Fatal(err)
	}
	w.state = state
	w.cfg.Applications.Services[0].For = config.Duration{Duration: time.Minute}
	line := bffLog("11111111111111111111111111111111", "token=private-query")
	source.update(func() { source.lines = []string{line} })
	first := singleFinding(t, runComplete(t, w, scanTime), model.SeverityWarning)
	source.update(func() { source.lines = []string{line, line, line} })
	singleFinding(t, runComplete(t, w, scanTime.Add(time.Minute)), model.SeverityInfo)
	if err := state.Save(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "private-query") || strings.Contains(string(raw), "NOT_FOUND") || strings.Contains(string(raw), "trace_id") || strings.Contains(string(raw), "reviews") {
		t.Fatalf("history contains logs: %s", raw)
	}
	reloaded, err := correlator.LoadState(path)
	if err != nil {
		t.Fatal(err)
	}
	restarted := New(w.cfg, w.arsenal, reloaded)
	f := singleFinding(t, runComplete(t, restarted, scanTime.Add(2*time.Minute)), model.SeverityWarning)
	if f.ID != first.ID || f.Evidence[0].Details["new"] != "false" || !strings.Contains(f.Summary, "sustained") {
		t.Fatalf("restart lost identity/hold: %+v", f)
	}
	if !reloaded.ApplicationFamilies[f.Fingerprint].FirstSeen.Equal(scanTime) {
		t.Fatal("restart reset first seen")
	}
}

func TestExclusionsAreExactTypedAndServiceScoped(t *testing.T) {
	w, source := testWatcher(t)
	w.cfg.Applications.Services[0].Exclusions = []config.ApplicationExclusion{{Type: "context.Canceled", Reason: "Confirmed cancellation for this target"}}
	source.update(func() {
		source.lines = []string{`{"error.type":"context.Canceled"}`, `{"error.type":"context.CanceledOther"}`, bffLog("11111111111111111111111111111111", "")}
	})
	findings := runComplete(t, w, scanTime)
	if len(findings) != 2 {
		t.Fatalf("exclusion matched prefix or suppressed HTTP500 NOT_FOUND: %+v", findings)
	}
	for _, f := range findings {
		if f.Evidence[0].Details["error_type"] == "context.canceled" {
			t.Fatal("exact exclusion ignored")
		}
	}
	other := w.cfg.Applications.Services[0]
	other.Name, other.Exclusions = "notifier", nil
	w.cfg.Applications.Services = append(w.cfg.Applications.Services, other)
	findings = runComplete(t, w, scanTime.Add(time.Minute))
	if len(findings) != 5 {
		t.Fatalf("exclusion leaked to another target: %+v", findings)
	}
	for _, f := range findings {
		if f.Evidence[0].Details["error_type"] == "context.canceled" && f.Service != "notifier" {
			t.Fatal("excluded family returned for original target")
		}
	}
	w.cfg.Applications.Services = w.cfg.Applications.Services[:1]
	w.cfg.Applications.Services[0].Exclusions[0].Reason = ""
	if findings = runComplete(t, w, scanTime.Add(2*time.Minute)); len(findings) != 3 {
		t.Fatal("unjustified exclusion suppressed an error")
	}
}

func TestHistoryRetentionAndStatusSnapshots(t *testing.T) {
	w, source := testWatcher(t)
	w.state.ApplicationFamilies["expired-hash"] = correlator.ApplicationFamilyRecord{Cluster: "production", Namespace: "apps", Service: "api-gateway", FirstSeen: scanTime.Add(-8 * 24 * time.Hour), LastSeen: scanTime.Add(-8 * 24 * time.Hour)}
	w.state.ApplicationFamilies["retained-hash"] = correlator.ApplicationFamilyRecord{Cluster: "production", Namespace: "apps", Service: "api-gateway", FirstSeen: scanTime.Add(-time.Hour), LastSeen: scanTime.Add(-time.Hour)}
	runComplete(t, w, scanTime)
	if _, ok := w.state.ApplicationFamilies["expired-hash"]; ok {
		t.Fatal("expired family retained")
	}
	if _, ok := w.state.ApplicationFamilies["retained-hash"]; !ok {
		t.Fatal("recent family discarded on quiet scan")
	}
	statuses := w.Statuses()
	statuses[0].State = "corrupted"
	if w.Statuses()[0].State != "healthy" {
		t.Fatal("Statuses exposed mutable watcher storage")
	}
	source.update(func() { source.lines = []string{bffLog("11111111111111111111111111111111", "")} })
	runComplete(t, w, scanTime.Add(time.Minute))
	if len(w.Statuses()) != 1 || w.Statuses()[0].State != "firing" {
		t.Fatal("statuses accumulated across scans")
	}
}

func TestLabelSelectorsAreExactAndEscaped(t *testing.T) {
	w, source := testWatcher(t)
	w.cfg.Applications.Services[0].Cluster = "prod\"|=\"injection"
	w.cfg.Applications.Services[0].Namespace = "apps\\scope"
	w.cfg.Applications.Services[0].Name = "api-gateway\nother"
	runComplete(t, w, scanTime)
	source.mu.Lock()
	defer source.mu.Unlock()
	want := `{cluster="prod\"|=\"injection",namespace="apps\\scope",service_name="api-gateway\nother",level=~"(?i)error|fatal|panic"}`
	if source.queries[0] != want {
		t.Fatalf("selector interpolation unsafe: %q want %q", source.queries[0], want)
	}
}
