package notify

import (
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func fluxIncident(kind, cluster, namespace, name, ready string, severity model.Severity) model.Incident {
	inc := model.Incident{
		Fingerprint: kind + "/" + cluster + "/" + namespace + "/" + name,
		Severity:    severity,
		Category:    model.CategoryHelm,
		Cluster:     cluster,
		Title:       "Flux " + kind + " not ready (" + name + ")",
		Summary:     kind + " " + namespace + "/" + name + " ready=" + ready,
		RootCause: model.Finding{
			Watcher:   "helm",
			Category:  model.CategoryHelm,
			Severity:  severity,
			Namespace: namespace,
			Service:   name,
			Resource:  kind + " " + namespace + "/" + name,
			Labels:    map[string]string{"flux_kind": kind, "flux_ready": ready},
		},
		FirstSeen: time.Unix(1794419200, 0),
	}
	return inc
}

func TestFluxBurstIsGroupedWithoutClaimingCause(t *testing.T) {
	incidents := []model.Incident{
		fluxIncident("Kustomization", "dev", "flux-system", "apps", "False", model.SeverityCritical),
		fluxIncident("Kustomization", "dev", "flux-system", "secrets", "False", model.SeverityCritical),
		fluxIncident("Kustomization", "dev", "flux-system", "infrastructure", "Unknown", model.SeverityWarning),
		fluxIncident("Kustomization", "production", "flux-system", "apps", "False", model.SeverityCritical),
	}
	report := model.Report{Clusters: []string{"production", "dev"}, Incidents: incidents}
	out := RenderTelegramAlerts(report, incidents)
	for _, name := range []string{"apps", "secrets", "infrastructure"} {
		if !strings.Contains(out, "flux-system/"+name) {
			t.Errorf("group hides %s: %s", name, out)
		}
	}
	if !strings.Contains(out, "Flux Kustomization: 3 объектов не Ready") || !strings.Contains(out, "· <code>dev</code>") {
		t.Fatalf("unexpected Dev group header: %s", out)
	}
	if !strings.Contains(out, "production") {
		t.Fatalf("production object disappeared: %s", out)
	}
	if !strings.Contains(out, "Общая причина или общий коммит не установлены") {
		t.Fatalf("grouping must not assert an unproven common cause: %s", out)
	}
	if strings.Contains(out, "плохой git-коммит") {
		t.Fatalf("group invented a bad-commit cause: %s", out)
	}
}

func TestFluxGroupingKeepsDistinctClassesAndSingleton(t *testing.T) {
	repo := model.Incident{
		Fingerprint: "repo",
		Severity:    model.SeverityCritical,
		Cluster:     "dev",
		Title:       "Flux HelmRepository not ready (app-charts)",
		RootCause: model.Finding{
			Watcher: "helm", Namespace: "apps", Service: "app-charts",
			Resource: "HelmRepository apps/app-charts",
			Labels:   map[string]string{"flux_kind": "HelmRepository", "flux_ready": "False"},
		},
	}
	rel := fluxIncident("HelmRelease", "dev", "apps", "auth-api", "False", model.SeverityCritical)
	maintenance := fluxIncident("Kustomization", "dev", "flux-system", "alloy", "False", model.SeverityWarning)
	maintenance.RootCause.Maintenance = true

	groups := notificationGroups([]model.Incident{repo, rel, maintenance})
	grouped := 0
	for _, g := range groups {
		if g.scope != "" {
			grouped++
			if len(g.incidents) < 2 {
				t.Fatalf("singleton exposed as group: %+v", g)
			}
		}
	}
	if grouped != 0 || len(groups) != 3 {
		t.Fatalf("HelmRepository/maintenance/singleton must stay individual: groups=%+v", groups)
	}
}
