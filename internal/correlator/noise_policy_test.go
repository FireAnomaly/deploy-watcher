package correlator

import (
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func holdIncident(severity model.Severity, hold time.Duration) model.Incident {
	return model.Incident{
		Fingerprint: "pod-pending",
		Severity:    severity,
		Cluster:     "production",
		Title:       "Pod pending",
		RootCause:   model.Finding{Watcher: "degradation", HoldFor: hold},
	}
}

func TestPendingDefersTransientWarningUntilSustained(t *testing.T) {
	st, err := LoadState("")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1794419200, 0)
	inc := []model.Incident{holdIncident(model.SeverityWarning, 5*time.Minute)}
	scans := []struct {
		at        time.Duration
		completed []string
	}{
		{0, []string{"degradation"}},
		{2 * time.Minute, []string{"degradation"}},
		{4 * time.Minute, []string{"degradation"}},
	}
	for _, scan := range scans {
		st.Observe(inc, start.Add(scan.at), scan.completed, []string{"production"})
		if got := st.Pending(inc, "telegram:2", start.Add(scan.at), time.Hour); len(got) != 0 {
			t.Fatalf("transient warning at %s was delivered: %+v", scan.at, got)
		}
	}
	at := start.Add(6 * time.Minute)
	st.Observe(inc, at, []string{"degradation"}, []string{"production"})
	if got := st.Pending(inc, "telegram:2", at, time.Hour); len(got) != 1 {
		t.Fatalf("sustained warning was not delivered: %+v", got)
	}
}

func TestPendingHoldResetsOnIncompleteObservation(t *testing.T) {
	st, err := LoadState("")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1794419200, 0)
	inc := []model.Incident{holdIncident(model.SeverityWarning, 5*time.Minute)}
	for _, minute := range []int{0, 3} {
		st.Observe(inc, start.Add(time.Duration(minute)*time.Minute), []string{"degradation"}, []string{"production"})
	}
	// Degradation watcher failed: the symptom was seen, but the interval cannot
	// count as a successful observation and must not accumulate hold time.
	st.Observe(inc, start.Add(4*time.Minute), nil, []string{"production"})
	st.Observe(inc, start.Add(7*time.Minute), []string{"degradation"}, []string{"production"})
	if got := st.Pending(inc, "telegram:2", start.Add(7*time.Minute), time.Hour); len(got) != 0 {
		t.Fatalf("incomplete scan accumulated hold time: %+v", got)
	}
	st.Observe(inc, start.Add(10*time.Minute), []string{"degradation"}, []string{"production"})
	if got := st.Pending(inc, "telegram:2", start.Add(10*time.Minute), time.Hour); len(got) != 1 {
		t.Fatalf("hold never completed after recovery of source: %+v", got)
	}
}

func TestPendingNeverHoldsConfirmedCritical(t *testing.T) {
	st, err := LoadState("")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1794419200, 0)
	inc := []model.Incident{holdIncident(model.SeverityCritical, 5*time.Minute)}
	st.Observe(inc, at, []string{"degradation"}, []string{"production"})
	if got := st.Pending(inc, "telegram:2", at, time.Hour); len(got) != 1 {
		t.Fatalf("critical fault was delayed by a transient-condition hold: %+v", got)
	}
}

func TestMaintenanceIncidentIsReportOnlyUnlessOptedIn(t *testing.T) {
	inc := model.Incident{
		Severity: model.SeverityWarning,
		RootCause: model.Finding{
			Watcher: "helm", Maintenance: true,
		},
	}
	if inc.NotificationEligible(false) {
		t.Fatal("maintenance finding was pushed without opt-in")
	}
	if !inc.NotificationEligible(true) {
		t.Fatal("maintenance opt-in did not enable push")
	}
	outage := model.Incident{
		Severity:  model.SeverityCritical,
		RootCause: model.Finding{Watcher: "helm", Maintenance: true},
		Impacted:  []model.Finding{{Watcher: "helm", Severity: model.SeverityCritical}},
	}
	if !outage.NotificationEligible(false) {
		t.Fatal("real outage beneath a maintenance root was suppressed")
	}
}
