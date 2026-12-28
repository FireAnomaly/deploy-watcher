package correlator

import (
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func ackTestIncident(fp string, sev model.Severity) model.Incident {
	return model.Incident{
		Fingerprint: fp,
		Severity:    sev,
		RootCause: model.Finding{
			Fingerprint: fp,
			Watcher:     "helm",
			Severity:    sev,
		},
	}
}

func TestAckSuppressesRemindersUntilEscalation(t *testing.T) {
	store := &StateStore{Records: map[string]StateRecord{}}
	now := time.Unix(1796014800, 0).UTC()
	inc := ackTestIncident("fp-ack", model.SeverityWarning)

	store.Observe([]model.Incident{inc}, now, []string{"helm"}, []string{"dev"})
	if done, err := store.Ack("fp-ack"); !done || err != nil {
		t.Fatalf("ack active incident: done=%v err=%v", done, err)
	}
	if got := store.Pending([]model.Incident{inc}, "telegram:x", now.Add(time.Hour), time.Hour); len(got) != 0 {
		t.Fatalf("acked incident must not remind: %+v", got)
	}

	// Escalation bumps the revision: the same incident notifies again.
	escalated := ackTestIncident("fp-ack", model.SeverityCritical)
	store.Observe([]model.Incident{escalated}, now.Add(2*time.Hour), []string{"helm"}, []string{"dev"})
	if got := store.Pending([]model.Incident{escalated}, "telegram:x", now.Add(2*time.Hour), time.Hour); len(got) != 1 {
		t.Fatalf("escalation must break through ack: %+v", got)
	}

	if done, _ := store.Ack("fp-missing"); done {
		t.Fatal("ack of unknown fingerprint must report not-done")
	}
}

func TestSilenceSuppressesUntilExpiry(t *testing.T) {
	store := &StateStore{Records: map[string]StateRecord{}}
	now := time.Unix(1796014800, 0).UTC()
	inc := ackTestIncident("fp-sil", model.SeverityCritical)

	store.Observe([]model.Incident{inc}, now, []string{"helm"}, []string{"dev"})
	if done, err := store.Silence("fp-sil", now.Add(4*time.Hour)); !done || err != nil {
		t.Fatalf("silence active incident: done=%v err=%v", done, err)
	}
	if got := store.Pending([]model.Incident{inc}, "telegram:x", now.Add(time.Hour), time.Hour); len(got) != 0 {
		t.Fatalf("silenced incident must not notify: %+v", got)
	}
	// Silence holds even across escalation, but expires on schedule.
	escalated := ackTestIncident("fp-sil", model.SeverityCritical)
	store.Observe([]model.Incident{escalated}, now.Add(2*time.Hour), []string{"helm"}, []string{"dev"})
	if got := store.Pending([]model.Incident{escalated}, "telegram:x", now.Add(2*time.Hour), time.Hour); len(got) != 0 {
		t.Fatalf("silence must hold across escalation until expiry: %+v", got)
	}
	if got := store.Pending([]model.Incident{escalated}, "telegram:x", now.Add(5*time.Hour), time.Hour); len(got) != 1 {
		t.Fatalf("expired silence must notify again: %+v", got)
	}
}
