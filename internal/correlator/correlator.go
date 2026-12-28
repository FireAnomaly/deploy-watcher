package correlator

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

// Correlate groups raw findings into root-cause incidents so downstream symptoms
// (e.g. HelmRelease auth-api NotReady + Loki OCI timeout logs) collapse under the
// root-cause finding (e.g. HelmRepository app-charts NotReady).
func Correlate(findings []model.Finding) []model.Incident {
	if len(findings) == 0 {
		return nil
	}

	rootIdxByKey := map[string]int{}
	roots := make([]model.Finding, 0, len(findings))
	var dependents []model.Finding

	// Pass 1: preserve explicit root-cause findings first, collapsing duplicate RootCauseKeys.
	for i := range findings {
		findings[i].EnsureIDs()
		f := findings[i]
		if f.RootCauseKey != "" {
			if _, exists := rootIdxByKey[f.RootCauseKey]; !exists {
				rootIdxByKey[f.RootCauseKey] = len(roots)
				roots = append(roots, f)
			} else {
				if f.AffectedByKey == "" {
					f.AffectedByKey = f.RootCauseKey
				}
				dependents = append(dependents, f)
			}
			continue
		}
		if f.AffectedByKey == "" {
			roots = append(roots, f)
		} else {
			dependents = append(dependents, f)
		}
	}

	impactedByRootIdx := map[int][]model.Finding{}
	for _, dep := range dependents {
		if idx, ok := rootIdxByKey[dep.AffectedByKey]; ok {
			impactedByRootIdx[idx] = append(impactedByRootIdx[idx], dep)
		} else {
			// Root cause wasn't emitted independently — keep dependent visible as its own incident.
			roots = append(roots, dep)
		}
	}

	incidents := make([]model.Incident, 0, len(roots))
	for idx, root := range roots {
		impacted := impactedByRootIdx[idx]
		sev := root.Severity
		links := collectLinks(root)
		for _, imp := range impacted {
			sev = model.MaxSeverity(sev, imp.Severity)
			links = appendUnique(links, collectLinks(imp)...)
		}

		summary := root.Summary
		if len(impacted) > 0 {
			summary = fmt.Sprintf("%s (+%d correlated symptom(s))", root.Summary, len(impacted))
		}

		fp := incidentFingerprint(root, impacted)
		incidents = append(incidents, model.Incident{
			ID:           "inc-" + fp,
			Fingerprint:  fp,
			Severity:     sev,
			Category:     root.Category,
			Cluster:      root.Cluster,
			Title:        root.Title,
			Summary:      summary,
			RootCause:    root,
			Impacted:     impacted,
			FirstSeen:    root.DetectedAt,
			LastSeen:     root.DetectedAt,
			Occurrences:  1,
			ExploreLinks: links,
		})
	}

	sort.Slice(incidents, func(i, j int) bool {
		if incidents[i].Severity.Rank() != incidents[j].Severity.Rank() {
			return incidents[i].Severity.Rank() > incidents[j].Severity.Rank()
		}
		if incidents[i].Cluster != incidents[j].Cluster {
			return incidents[i].Cluster < incidents[j].Cluster
		}
		return incidents[i].Title < incidents[j].Title
	})
	return incidents
}

func incidentFingerprint(root model.Finding, _ []model.Finding) string {
	h := sha256.New()
	_, _ = h.Write([]byte(root.Fingerprint))
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:8])
}

func collectLinks(f model.Finding) []string {
	var links []string
	for _, ev := range f.Evidence {
		if ev.URL != "" {
			links = appendUnique(links, ev.URL)
		}
	}
	return links
}

func appendUnique(dst []string, items ...string) []string {
	seen := make(map[string]bool, len(dst))
	for _, s := range dst {
		seen[s] = true
	}
	for _, s := range items {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		dst = append(dst, s)
	}
	return dst
}

type DeliveryRecord struct {
	Revision uint64    `json:"revision"`
	SentAt   time.Time `json:"sent_at"`
}

type StateRecord struct {
	Fingerprint       string                    `json:"fingerprint"`
	Watcher           string                    `json:"watcher"`
	Cluster           string                    `json:"cluster,omitempty"`
	Severity          model.Severity            `json:"severity"`
	Active            bool                      `json:"active"`
	Revision          uint64                    `json:"revision"`
	FirstSeen         time.Time                 `json:"first_seen"`
	LastSeen          time.Time                 `json:"last_seen"`
	Occurrences       int                       `json:"occurrences"`
	Deliveries        map[string]DeliveryRecord `json:"deliveries,omitempty"`
	DeliveryAttempted bool                      `json:"delivery_attempted,omitempty"`
	ObservedFor       time.Duration             `json:"observed_for,omitempty"`
	HoldObservation   bool                      `json:"hold_observation,omitempty"`
	// AckedRevision suppresses reminders for one occurrence; an escalation or
	// refire bumps Revision past it and the incident notifies again.
	AckedRevision uint64 `json:"acked_revision,omitempty"`
	// SilencedUntil suppresses the incident regardless of revision until expiry.
	SilencedUntil time.Time `json:"silenced_until,omitempty"`
}

type StateStore struct {
	mu                  sync.Mutex
	path                string
	Records             map[string]StateRecord             `json:"records"`
	ApplicationFamilies map[string]ApplicationFamilyRecord `json:"application_families"`
}

func LoadState(path string) (*StateStore, error) {
	st := &StateStore{
		path:                strings.TrimSpace(path),
		Records:             map[string]StateRecord{},
		ApplicationFamilies: map[string]ApplicationFamilyRecord{},
	}
	if st.path == "" {
		return st, nil
	}
	raw, err := os.ReadFile(st.path)
	if os.IsNotExist(err) {
		return st, nil
	}
	if err != nil {
		return st, fmt.Errorf("read state %s: %w", st.path, err)
	}
	records, families, err := decodeState(raw)
	if err != nil {
		return st, fmt.Errorf("parse state %s: %w", st.path, err)
	}
	st.Records = records
	st.ApplicationFamilies = families
	return st, nil
}

// Observe tracks incident transitions independently of notification delivery.
// Only successful watcher scans may resolve absent incidents in selected clusters.
func (s *StateStore) Observe(incidents []model.Incident, now time.Time, completedWatchers, clusters []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	active := make(map[string]bool, len(incidents))
	for i := range incidents {
		inc := &incidents[i]
		active[inc.Fingerprint] = true
		rec, seen := s.Records[inc.Fingerprint]
		complete := false
		for _, watcher := range completedWatchers {
			if watcher == inc.RootCause.Watcher {
				complete = true
				break
			}
		}
		if !seen || !rec.Active {
			rec = StateRecord{
				Fingerprint: inc.Fingerprint,
				Watcher:     inc.RootCause.Watcher,
				Cluster:     inc.Cluster,
				Severity:    inc.Severity,
				Active:      true,
				Revision:    rec.Revision + 1,
				FirstSeen:   now,
			}
		} else if inc.Severity.Rank() > rec.Severity.Rank() {
			rec.Revision++
		}
		// Existing acknowledged lifecycles already qualified under the previous
		// policy. Preserve their cooldown and cross-recipient retry semantics.
		if len(rec.Deliveries) > 0 && rec.ObservedFor < inc.NotificationHoldFor() {
			rec.ObservedFor = inc.NotificationHoldFor()
		}
		if complete && rec.HoldObservation && now.After(rec.LastSeen) {
			rec.ObservedFor += now.Sub(rec.LastSeen)
		}
		rec.HoldObservation = complete
		rec.Severity = inc.Severity
		rec.LastSeen = now
		rec.Occurrences++
		inc.FirstSeen = rec.FirstSeen
		inc.LastSeen = now
		inc.Occurrences = rec.Occurrences
		s.Records[inc.Fingerprint] = rec
	}

	for fp, rec := range s.Records {
		if active[fp] {
			continue
		}
		// Unknown scans break the observation interval, not the active lifecycle.
		rec.HoldObservation = false
		s.Records[fp] = rec
		complete := false
		for _, watcher := range completedWatchers {
			if watcher == rec.Watcher {
				complete = true
				break
			}
		}
		if complete && clusterObserved(rec.Cluster, clusters) {
			rec.Active = false
			s.Records[fp] = rec
		}
		if !rec.Active && now.Sub(rec.LastSeen) > 24*time.Hour {
			delete(s.Records, fp)
		}
	}
}

// clusterObserved mirrors the watchers' cluster scope. The "monitoring"
// pseudo-cluster is always scanned (monitoring-stack checks are not tied to a
// configured cluster), so absence there is evidence of recovery too.
func clusterObserved(cluster string, clusters []string) bool {
	if cluster == "" || cluster == "monitoring" || len(clusters) == 0 {
		return true
	}
	for _, c := range clusters {
		if c == cluster {
			return true
		}
	}
	return false
}

// Pending returns incidents not successfully delivered to this destination for
// the current occurrence/escalation, or whose last delivery passed cooldown.
func (s *StateStore) Pending(incidents []model.Incident, destination string, now time.Time, cooldown time.Duration) []model.Incident {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cooldown <= 0 {
		cooldown = 15 * time.Minute
	}
	var pending []model.Incident
	for _, inc := range incidents {
		rec, ok := s.Records[inc.Fingerprint]
		if !ok || !rec.Active {
			continue
		}
		if rec.AckedRevision != 0 && rec.AckedRevision == rec.Revision {
			continue
		}
		if now.Before(rec.SilencedUntil) {
			continue
		}
		if rec.ObservedFor < inc.NotificationHoldFor() {
			continue
		}
		delivery, sent := rec.Deliveries[destination]
		if !sent || delivery.Revision != rec.Revision || now.Sub(delivery.SentAt) >= cooldown {
			pending = append(pending, inc)
		}
	}
	return pending
}

// Ack suppresses reminders for the incident's current occurrence; an
// escalation or refire bumps Revision past AckedRevision and notifies again.
func (s *StateStore) Ack(fingerprint string) (bool, error) {
	s.mu.Lock()
	rec, ok := s.Records[fingerprint]
	if !ok || !rec.Active {
		s.mu.Unlock()
		return false, nil
	}
	rec.AckedRevision = rec.Revision
	s.Records[fingerprint] = rec
	s.mu.Unlock()
	return true, s.Save()
}

// Silence suppresses the incident, regardless of escalation, until `until`.
func (s *StateStore) Silence(fingerprint string, until time.Time) (bool, error) {
	s.mu.Lock()
	rec, ok := s.Records[fingerprint]
	if !ok || !rec.Active {
		s.mu.Unlock()
		return false, nil
	}
	rec.SilencedUntil = until
	s.Records[fingerprint] = rec
	s.mu.Unlock()
	return true, s.Save()
}

// MarkAttempted flags delivery attempts so shadow-baseline incidents keep
// their first-push semantics; safe for concurrent callback writers.
func (s *StateStore) MarkAttempted(fingerprints []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, fp := range fingerprints {
		record := s.Records[fp]
		record.DeliveryAttempted = true
		s.Records[fp] = record
	}
}

// Record returns a snapshot of one state record, safe for concurrent readers.
func (s *StateStore) Record(fingerprint string) (StateRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.Records[fingerprint]
	return rec, ok
}

// ReplaceFrom swaps in records freshly loaded from disk (another writer may
// have saved between scans) without copying the mutex.
func (s *StateStore) ReplaceFrom(other *StateStore) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Records = other.Records
	s.ApplicationFamilies = other.ApplicationFamilies
}

// MarkDelivered acknowledges only a successful send to one destination.
func (s *StateStore) MarkDelivered(incidents []model.Incident, destination string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, inc := range incidents {
		rec, ok := s.Records[inc.Fingerprint]
		if !ok {
			continue
		}
		if rec.Deliveries == nil {
			rec.Deliveries = map[string]DeliveryRecord{}
		}
		rec.Deliveries[destination] = DeliveryRecord{Revision: rec.Revision, SentAt: now}
		s.Records[inc.Fingerprint] = rec
	}
}

func (s *StateStore) Save() error {
	if s.path == "" {
		return nil
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir state dir: %w", err)
	}
	s.mu.Lock()
	data, err := json.MarshalIndent(stateEnvelope{
		Version:             2,
		Records:             s.Records,
		ApplicationFamilies: s.ApplicationFamilies,
	}, "", "  ")
	s.mu.Unlock()
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(s.path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), s.path)
}
