package infra

import (
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestClassifyFluxLogSamples(t *testing.T) {
	for _, tc := range []struct {
		name    string
		samples []string
		want    fluxFailureClass
	}{
		{"empty", nil, fluxClassUnknown},
		{"rollout in progress", []string{"health check failed after 1m0s: timeout waiting for: [HelmRepository/flux-system/grafana status: 'InProgress']"}, fluxClassTransient},
		{"dependent failed beats in-progress", []string{"timeout waiting for: [HelmRepository/flux-system/grafana status: 'False', HelmRepository/flux-system/loki status: 'InProgress']"}, fluxClassFailed},
		{"unauthorized", []string{"failed to fetch: 401 Unauthorized"}, fluxClassFailed},
		{"registry login timeout", []string{"failed to login to registry 'oci://registry.example.com/registry': Client.Timeout exceeded"}, fluxClassFailed},
		{"chart missing", []string{"chart service version 1.6.2 not found in index"}, fluxClassFailed},
		{"unrelated text", []string{"reconcile queue drained"}, fluxClassUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyFluxLogSamples(tc.samples); got != tc.want {
				t.Fatalf("classifyFluxLogSamples(%v) = %v, want %v", tc.samples, got, tc.want)
			}
		})
	}
}

func fluxTestWatcher(cfg config.Config) *HelmWatcher {
	return NewHelmWatcher(cfg, detect.Arsenal{Prometheus: clients.NewPrometheusClient("http://metrics.invalid", "", "prom", "", time.Second)})
}

func TestFluxRolloutInProgressHoldsWarningAndCorrelates(t *testing.T) {
	cfg := config.Default()
	watcher := fluxTestWatcher(cfg)
	now := time.Unix(1796014800, 0).UTC()

	objects := []fluxObject{
		{Cluster: "dev", Kind: "HelmRepository", Namespace: "flux-system", Name: "grafana", Ready: "False"},
		{Cluster: "dev", Kind: "HelmRepository", Namespace: "flux-system", Name: "ingress-nginx", Ready: "False"},
		{Cluster: "dev", Kind: "Kustomization", Namespace: "flux-system", Name: "sources", Ready: "False", Revision: "v1.35@sha1:045bbd25"},
	}
	lokiErrors := map[string][]clients.LogEntry{
		"dev": {
			{Line: `{"level":"error","controller":"kustomization","name":"sources","error":"health check failed after 1m0.040036448s: timeout waiting for: [HelmRepository/flux-system/grafana status: 'InProgress', HelmRepository/flux-system/ingress-nginx status: 'InProgress']"}`},
		},
	}

	findings := watcher.evaluateFluxStates(objects, lokiErrors, now)
	if len(findings) != 3 {
		t.Fatalf("got %d findings, want 3: %+v", len(findings), findings)
	}
	for _, f := range findings {
		if f.Severity != model.SeverityWarning {
			t.Errorf("%s: severity = %s, want warning for rollout in progress", f.Resource, f.Severity)
		}
		if f.HoldFor != cfg.Helm.NotReadyFor.Duration {
			t.Errorf("%s: hold = %s, want %s", f.Resource, f.HoldFor, cfg.Helm.NotReadyFor.Duration)
		}
		switch f.Service {
		case "sources":
			if f.AffectedByKey != "flux-source:dev:flux-system:grafana" {
				t.Errorf("kustomization affectedBy = %q, want flux-source:dev:flux-system:grafana", f.AffectedByKey)
			}
			if !strings.Contains(f.Summary, "rollout/reconcile in progress") {
				t.Errorf("summary misses transient note: %q", f.Summary)
			}
		case "grafana", "ingress-nginx":
			if f.RootCauseKey == "" {
				t.Errorf("source %s must stay a root cause", f.Service)
			}
		}
	}
}

func TestFluxExplicitFailureStaysCritical(t *testing.T) {
	cfg := config.Default()
	watcher := fluxTestWatcher(cfg)
	now := time.Unix(1796014800, 0).UTC()

	objects := []fluxObject{
		{Cluster: "production", Kind: "HelmRepository", Namespace: "flux-system", Name: "app-charts", Ready: "False"},
	}
	lokiErrors := map[string][]clients.LogEntry{
		"production": {
			{Line: `{"level":"error","name":"app-charts","error":"failed to fetch https://charts.example.com/index.yaml: 401 Unauthorized"}`},
		},
	}

	findings := watcher.evaluateFluxStates(objects, lokiErrors, now)
	if len(findings) != 1 {
		t.Fatalf("got %d findings, want 1: %+v", len(findings), findings)
	}
	f := findings[0]
	if f.Severity != model.SeverityCritical || f.HoldFor != 0 {
		t.Fatalf("explicit failure must page immediately: severity=%s hold=%s", f.Severity, f.HoldFor)
	}
}

func TestFluxStuckTransientEscalatesToCritical(t *testing.T) {
	cfg := config.Default()
	watcher := fluxTestWatcher(cfg)
	now := time.Unix(1796014800, 0).UTC()

	objects := []fluxObject{
		{Cluster: "dev", Kind: "Kustomization", Namespace: "flux-system", Name: "sources", Ready: "False"},
	}
	lokiErrors := map[string][]clients.LogEntry{
		"dev": {
			{Line: `{"level":"error","name":"sources","error":"health check failed: timeout waiting for: [HelmRepository/flux-system/grafana status: 'InProgress']"}`},
		},
	}

	// First scan: transient, held warning.
	findings := watcher.evaluateFluxStates(objects, lokiErrors, now)
	if len(findings) != 1 || findings[0].Severity != model.SeverityWarning {
		t.Fatalf("first scan must hold a warning: %+v", findings)
	}

	// Same object still not ready long after escalate_after: page as critical.
	later := now.Add(cfg.Helm.EscalateAfter.Duration + time.Minute)
	findings = watcher.evaluateFluxStates(objects, lokiErrors, later)
	if len(findings) != 1 {
		t.Fatalf("got %d findings, want 1: %+v", len(findings), findings)
	}
	f := findings[0]
	if f.Severity != model.SeverityCritical || f.HoldFor != 0 {
		t.Fatalf("stuck transient must escalate: severity=%s hold=%s", f.Severity, f.HoldFor)
	}
	if !strings.Contains(f.Summary, "escalating") {
		t.Fatalf("summary misses escalation note: %q", f.Summary)
	}
}

func TestFluxSeverityOverrideDowngradesDevInfra(t *testing.T) {
	cfg := config.Default()
	cfg.Helm.SeverityOverrides = []config.HelmSeverityOverride{
		{Cluster: "dev", Namespaces: []string{"!apps"}, Severity: "warning", HoldFor: config.Duration{Duration: 15 * time.Minute}},
	}
	watcher := fluxTestWatcher(cfg)
	now := time.Unix(1796014800, 0).UTC()

	objects := []fluxObject{
		{Cluster: "dev", Kind: "HelmRepository", Namespace: "flux-system", Name: "grafana", Ready: "False"},
		{Cluster: "dev", Kind: "HelmRelease", Namespace: "apps", Name: "auth-api", Ready: "False"},
		{Cluster: "production", Kind: "HelmRepository", Namespace: "flux-system", Name: "grafana", Ready: "False"},
	}
	lokiErrors := map[string][]clients.LogEntry{
		"dev":        {{Line: `{"level":"error","name":"grafana","error":"401 Unauthorized"}`}, {Line: `{"level":"error","name":"auth-api","error":"401 Unauthorized"}`}},
		"production": {{Line: `{"level":"error","name":"grafana","error":"401 Unauthorized"}`}},
	}

	findings := watcher.evaluateFluxStates(objects, lokiErrors, now)
	if len(findings) != 3 {
		t.Fatalf("got %d findings, want 3: %+v", len(findings), findings)
	}
	for _, f := range findings {
		switch {
		case f.Cluster == "dev" && f.Namespace == "flux-system":
			if f.Severity != model.SeverityWarning || f.HoldFor != 15*time.Minute {
				t.Errorf("dev infra must be downgraded: severity=%s hold=%s", f.Severity, f.HoldFor)
			}
		case f.Cluster == "dev" && f.Namespace == "apps":
			if f.Severity != model.SeverityCritical {
				t.Errorf("dev apps must stay critical on explicit failure: severity=%s", f.Severity)
			}
		case f.Cluster == "production":
			if f.Severity != model.SeverityCritical {
				t.Errorf("production must stay critical on explicit failure: severity=%s", f.Severity)
			}
		}
	}
}

func TestParseFluxWaitEntries(t *testing.T) {
	entries := parseFluxWaitEntries([]string{
		"health check failed after 1m0s: timeout waiting for: [HelmRepository/flux-system/grafana status: 'InProgress', HelmRepository/flux-system/ingress-nginx status: 'InProgress', Kustomization/flux-system/apps status: 'Unknown']",
	})
	if len(entries) != 3 {
		t.Fatalf("got %d entries, want 3: %+v", len(entries), entries)
	}
	if entries[0].kind != "HelmRepository" || entries[0].namespace != "flux-system" || entries[0].name != "grafana" || entries[0].status != "InProgress" {
		t.Fatalf("bad first entry: %+v", entries[0])
	}
}
