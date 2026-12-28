package correlator

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestCorrelateCollapsesSymptomsUnderRootCause(t *testing.T) {
	now := time.Unix(1794419200, 0)
	fRepo := model.Finding{
		Watcher:      "helm",
		Category:     model.CategoryHelm,
		Severity:     model.SeverityCritical,
		Cluster:      "production",
		Namespace:    "apps",
		Service:      "app-charts",
		Resource:     "HelmRepository apps/app-charts",
		Title:        "Flux HelmRepository not ready (app-charts)",
		Summary:      "OCI timeout",
		RootCauseKey: "flux-source:production:apps:app-charts",
		DetectedAt:   now,
	}
	fAuthz := model.Finding{
		Watcher:       "helm",
		Category:      model.CategoryHelm,
		Severity:      model.SeverityCritical,
		Cluster:       "production",
		Namespace:     "apps",
		Service:       "auth-api",
		Resource:      "HelmRelease apps/auth-api",
		Title:         "Flux HelmRelease not ready (auth-api)",
		Summary:       "install retries exhausted",
		AffectedByKey: "flux-source:production:apps:app-charts",
		DetectedAt:    now,
	}
	fLoki := model.Finding{
		Watcher:       "connections",
		Category:      model.CategoryConnection,
		Severity:      model.SeverityCritical,
		Cluster:       "production",
		Namespace:     "flux-system",
		Service:       "source-controller",
		Resource:      "logs/flux-system/source-controller",
		Title:         "Connection error log spike",
		Summary:       "registry.example.com timeout",
		AffectedByKey: "flux-source:production:apps:app-charts",
		DetectedAt:    now,
	}

	incidents := Correlate([]model.Finding{fAuthz, fLoki, fRepo})
	if len(incidents) != 1 {
		t.Fatalf("got %d incidents, want 1 correlated incident: %+v", len(incidents), incidents)
	}
	if incidents[0].RootCause.Service != "app-charts" {
		t.Fatalf("root cause = %q, want app-charts", incidents[0].RootCause.Service)
	}
	if len(incidents[0].Impacted) != 2 {
		t.Fatalf("impacted count = %d, want 2", len(incidents[0].Impacted))
	}
}

func TestStateStoreCooldownAndEscalation(t *testing.T) {
	stPath := filepath.Join(t.TempDir(), "state.json")
	st, err := LoadState(stPath)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Unix(1794419200, 0)
	incidents := []model.Incident{{
		Fingerprint: "disk",
		Severity:    model.SeverityWarning,
		Cluster:     "production",
		RootCause:   model.Finding{Watcher: "degradation"},
	}}
	st.Observe(incidents, t0, []string{"degradation"}, []string{"production"})
	if got := st.Pending(incidents, "webhook", t0, time.Hour); len(got) != 1 {
		t.Fatalf("initial incident not pending: %+v", got)
	}
	// An attempted send is not an acknowledgement.
	if got := st.Pending(incidents, "webhook", t0.Add(time.Minute), time.Hour); len(got) != 1 {
		t.Fatalf("failed send suppressed retry: %+v", got)
	}
	st.MarkDelivered(incidents, "webhook", t0)
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	st, err = LoadState(stPath)
	if err != nil {
		t.Fatal(err)
	}
	st.Observe(incidents, t0.Add(2*time.Minute), []string{"degradation"}, []string{"production"})
	if got := st.Pending(incidents, "webhook", t0.Add(2*time.Minute), time.Hour); len(got) != 0 {
		t.Fatalf("successful delivery lost on reload: %+v", got)
	}
	if got := st.Pending(incidents, "telegram", t0.Add(2*time.Minute), time.Hour); len(got) != 1 {
		t.Fatalf("webhook acknowledgement suppressed another channel: %+v", got)
	}
	incidents[0].Severity = model.SeverityCritical
	st.Observe(incidents, t0.Add(3*time.Minute), []string{"degradation"}, []string{"production"})
	if got := st.Pending(incidents, "webhook", t0.Add(3*time.Minute), time.Hour); len(got) != 1 {
		t.Fatalf("escalation suppressed: %+v", got)
	}
	st.MarkDelivered(incidents, "webhook", t0.Add(3*time.Minute))
	if got := st.Pending(incidents, "webhook", t0.Add(63*time.Minute), time.Hour); len(got) != 1 {
		t.Fatalf("cooldown boundary suppressed: %+v", got)
	}
}

func TestStateStoreTracksReescalationAndRecurrence(t *testing.T) {
	st, err := LoadState("")
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Unix(1794419200, 0)
	incidents := []model.Incident{{
		Fingerprint: "disk",
		Severity:    model.SeverityCritical,
		Cluster:     "production",
		RootCause:   model.Finding{Watcher: "degradation"},
	}}
	observe := func(minute int, current []model.Incident, completed []string, clusters []string) {
		st.Observe(current, t0.Add(time.Duration(minute)*time.Minute), completed, clusters)
	}
	observe(0, incidents, []string{"degradation"}, []string{"production"})
	st.MarkDelivered(incidents, "webhook", t0)
	incidents[0].Severity = model.SeverityWarning
	observe(1, incidents, []string{"degradation"}, []string{"production"})
	incidents[0].Severity = model.SeverityCritical
	observe(2, incidents, []string{"degradation"}, []string{"production"})
	if got := st.Pending(incidents, "webhook", t0.Add(2*time.Minute), time.Hour); len(got) != 1 {
		t.Fatalf("critical -> warning -> critical was suppressed: %+v", got)
	}
	st.MarkDelivered(incidents, "webhook", t0.Add(2*time.Minute))
	// Missing data, another watcher, or a different cluster cannot prove recovery.
	observe(3, nil, nil, []string{"production"})
	observe(4, nil, []string{"helm"}, []string{"production"})
	observe(5, nil, []string{"degradation"}, []string{"dev"})
	observe(6, incidents, []string{"degradation"}, []string{"production"})
	if got := st.Pending(incidents, "webhook", t0.Add(6*time.Minute), time.Hour); len(got) != 0 {
		t.Fatalf("incomplete scan incorrectly resolved incident: %+v", got)
	}
	observe(7, nil, []string{"degradation"}, []string{"production"})
	observe(8, incidents, []string{"degradation"}, []string{"production"})
	if got := st.Pending(incidents, "webhook", t0.Add(8*time.Minute), time.Hour); len(got) != 1 {
		t.Fatalf("recovered incident recurrence suppressed: %+v", got)
	}
	if incidents[0].Occurrences != 1 || !incidents[0].FirstSeen.Equal(t0.Add(8*time.Minute)) {
		t.Fatalf("recurrence did not start a new lifecycle: %+v", incidents[0])
	}
}

func TestStateStoreResolvesMonitoringPseudoCluster(t *testing.T) {
	st, err := LoadState("")
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Unix(1794419200, 0)
	incidents := []model.Incident{{
		Fingerprint: "monitoring-stack",
		Severity:    model.SeverityCritical,
		Cluster:     "monitoring",
		RootCause:   model.Finding{Watcher: "degradation"},
	}}
	selected := []string{"production", "dev"}
	st.Observe(incidents, t0, []string{"degradation"}, selected)
	if rec := st.Records["monitoring-stack"]; !rec.Active {
		t.Fatalf("monitoring pseudo-cluster incident not tracked: %+v", rec)
	}
	// The pseudo-cluster is always scanned, so absence in a completed scan is
	// recovery even though it is not listed in agent.clusters.
	st.Observe(nil, t0.Add(2*time.Minute), []string{"degradation"}, selected)
	if rec := st.Records["monitoring-stack"]; rec.Active {
		t.Fatalf("monitoring pseudo-cluster incident never resolved: %+v", rec)
	}
}

func TestCorrelateCollapsesDuplicateRootCauseKeys(t *testing.T) {
	now := time.Unix(1794419200, 0)
	f1 := model.Finding{
		Watcher:      "degradation",
		Category:     model.CategoryDegradation,
		Severity:     model.SeverityWarning,
		Cluster:      "production",
		Namespace:    "apps",
		Service:      "authorization",
		Resource:     "pod/apps/authorization-6469955f5b-fhx7b",
		Title:        "Container waiting (ImagePullBackOff): apps/authorization-6469955f5b-fhx7b",
		RootCauseKey: "workload-fail:production:apps:authorization",
		DetectedAt:   now,
	}
	f2 := model.Finding{
		Watcher:      "degradation",
		Category:     model.CategoryDegradation,
		Severity:     model.SeverityWarning,
		Cluster:      "production",
		Namespace:    "apps",
		Service:      "authorization",
		Resource:     "pod/apps/authorization-6469955f5b-mqng4",
		Title:        "Container waiting (ErrImagePull): apps/authorization-6469955f5b-mqng4",
		RootCauseKey: "workload-fail:production:apps:authorization",
		DetectedAt:   now,
	}
	fPending := model.Finding{
		Watcher:       "degradation",
		Category:      model.CategoryDegradation,
		Severity:      model.SeverityWarning,
		Cluster:       "production",
		Namespace:     "apps",
		Service:       "authorization",
		Resource:      "pod/apps/authorization-6469955f5b-mqng4",
		Title:         "Pod in phase Pending: apps/authorization-6469955f5b-mqng4",
		AffectedByKey: "workload-fail:production:apps:authorization",
		DetectedAt:    now,
	}

	incidents := Correlate([]model.Finding{f1, f2, fPending})
	if len(incidents) != 1 || len(incidents[0].Impacted) != 2 {
		t.Fatalf("expected 1 workload incident with 2 impacted symptoms, got %+v", incidents)
	}
}
