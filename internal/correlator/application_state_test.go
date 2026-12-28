package correlator

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func TestStateStoreMigratesLegacyDeliveryStateAndApplicationFamilies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	legacy := []byte(`{
  "delivered": {
    "fingerprint": "delivered", "watcher": "degradation", "cluster": "production",
    "severity": "warning", "active": true, "revision": 7,
    "first_seen": "2026-11-13T10:00:00Z", "last_seen": "2026-11-13T10:05:00Z", "occurrences": 12,
    "deliveries": {
      "webhook": {"revision": 7, "sent_at": "2026-11-13T10:05:00Z"},
      "telegram": {"revision": 6, "sent_at": "2026-11-13T10:04:00Z"}
    }
  },
  "retry": {
    "fingerprint": "retry", "watcher": "degradation", "cluster": "production",
    "severity": "critical", "active": true, "revision": 4,
    "first_seen": "2026-11-13T10:00:00Z", "last_seen": "2026-11-13T10:05:00Z", "occurrences": 5,
    "deliveries": {"webhook": {"revision": 3, "sent_at": "2026-11-13T10:04:00Z"}}
  },
  "resolved": {
    "fingerprint": "resolved", "watcher": "degradation", "cluster": "production",
    "severity": "warning", "active": false, "revision": 9,
    "first_seen": "2026-11-13T09:00:00Z", "last_seen": "2026-11-13T09:05:00Z", "occurrences": 20,
    "deliveries": {"webhook": {"revision": 9, "sent_at": "2026-11-13T09:05:00Z"}}
  }
}`)
	if err := os.WriteFile(path, legacy, 0o644); err != nil {
		t.Fatal(err)
	}
	st, err := LoadState(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, legacy) {
		t.Fatal("loading legacy state rewrote the file before explicit Save")
	}
	if st.ApplicationFamilies == nil || len(st.ApplicationFamilies) != 0 {
		t.Fatalf("legacy application families not initialized empty: %+v", st.ApplicationFamilies)
	}
	var original map[string]StateRecord
	if err := json.Unmarshal(legacy, &original); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(st.Records, original) {
		t.Fatalf("legacy records changed during load: %+v", st.Records)
	}
	now := time.Date(2026, 11, 13, 10, 6, 0, 0, time.UTC)
	incidents := []model.Incident{{Fingerprint: "delivered"}, {Fingerprint: "retry"}, {Fingerprint: "resolved"}}
	assertPending := func(t *testing.T, state *StateStore) {
		t.Helper()
		for destination, want := range map[string][]model.Incident{
			"webhook":  {incidents[1]},
			"telegram": {incidents[0], incidents[1]},
		} {
			if got := state.Pending(incidents, destination, now, time.Hour); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s pending = %+v, want %+v", destination, got, want)
			}
		}
	}
	assertPending(t, st)
	family := ApplicationFamilyRecord{
		Cluster: "production", Namespace: "apps", Service: "api-gateway",
		FirstSeen: now.Add(-time.Hour), LastSeen: now, AboveSince: now.Add(-5 * time.Minute),
	}
	st.ApplicationFamilies["stable-family"] = family
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var saved struct {
		Version             int                                `json:"version"`
		Records             map[string]StateRecord             `json:"records"`
		ApplicationFamilies map[string]ApplicationFamilyRecord `json:"application_families"`
	}
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Version != 2 || !reflect.DeepEqual(saved.Records, original) || !reflect.DeepEqual(saved.ApplicationFamilies, st.ApplicationFamilies) {
		t.Fatalf("unexpected saved envelope: %+v", saved)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("state permissions = %o, want 600", info.Mode().Perm())
	}
	reloaded, err := LoadState(path)
	if err != nil {
		t.Fatal(err)
	}
	assertPending(t, reloaded)
	if !reflect.DeepEqual(reloaded.Records, original) || !reflect.DeepEqual(reloaded.ApplicationFamilies, st.ApplicationFamilies) {
		t.Fatalf("state changed across restart: %+v", reloaded)
	}
	// Acknowledgements continue working on migrated delivery records.
	reloaded.MarkDelivered(incidents[:2], "telegram", now)
	if got := reloaded.Pending(incidents, "telegram", now, time.Hour); len(got) != 0 {
		t.Fatalf("migrated acknowledgement did not suppress delivery: %+v", got)
	}
}

func TestLoadStateInitializesAbsentMaps(t *testing.T) {
	for _, raw := range []string{`{}`, `{"version":2}`, `{"version":2,"records":null,"application_families":null}`} {
		t.Run(raw, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			st, err := LoadState(path)
			if err != nil {
				t.Fatal(err)
			}
			if st.Records == nil || st.ApplicationFamilies == nil {
				t.Fatalf("maps not initialized: %+v", st)
			}
		})
	}
	st, err := LoadState("")
	if err != nil || st.Records == nil || st.ApplicationFamilies == nil {
		t.Fatalf("in-memory state not initialized: %+v, %v", st, err)
	}
}

func TestLoadStateRejectsCorruptOrUnsupportedFormats(t *testing.T) {
	cases := map[string]string{
		"empty":                    "",
		"null":                     `null`,
		"array":                    `[]`,
		"truncated":                `{"version":2`,
		"trailing":                 `{"version":2} {}`,
		"future":                   `{"version":3,"records":{}}`,
		"old envelope":             `{"version":1,"records":{}}`,
		"missing version":          `{"records":{}}`,
		"families missing version": `{"application_families":{}}`,
		"null version":             `{"version":null}`,
		"string version":           `{"version":"2"}`,
		"unknown envelope field":   `{"version":2,"other":{}}`,
		"invalid records":          `{"version":2,"records":[]}`,
		"invalid families":         `{"version":2,"application_families":[]}`,
		"legacy null record":       `{"fp":null}`,
		"mismatched fingerprint":   `{"version":2,"records":{"fp":{"fingerprint":"other"}}}`,
		"invalid record time":      `{"fp":{"fingerprint":"fp","last_seen":"not a time"}}`,
		"unknown family field":     `{"version":2,"application_families":{"fp":{"raw_log":"secret"}}}`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadState(path); err == nil {
				t.Fatal("expected malformed or unsupported state to fail closed")
			}
			unchanged, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(unchanged) != raw {
				t.Fatal("failed load changed the original state file")
			}
		})
	}
}

func TestLoadStateAcceptsHistoricalFlatRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	legacy := []byte(`{
  "aa11": {"fingerprint":"aa11","severity":"warning","first_seen":"2026-11-12T10:00:00Z","last_seen":"2026-11-13T10:00:00Z","last_notified_at":"2026-11-13T10:00:00Z","occurrences":42}
}`)
	if err := os.WriteFile(path, legacy, 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := LoadState(path)
	if err != nil {
		t.Fatalf("upgrade blocked by historical state: %v", err)
	}
	rec, ok := st.Records["aa11"]
	if !ok || rec.Occurrences != 42 || rec.Severity != model.SeverityWarning {
		t.Fatalf("historical record lost: %+v", st.Records)
	}
	if rec.Active || rec.Deliveries != nil {
		t.Fatalf("historical record gained unproven state: %+v", rec)
	}
}
