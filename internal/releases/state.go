package releases

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type ReleaseState string

const (
	StateDetected ReleaseState = "DETECTED"
	StateApplying ReleaseState = "APPLYING"
	StateWatching ReleaseState = "WATCHING"
	StateReported ReleaseState = "REPORTED"
)

type TrackedService struct {
	Name              string `json:"name"`
	Namespace         string `json:"namespace"`
	Kustomization     string `json:"kustomization"`
	Kind              string `json:"kind"`
	OldImageTag       string `json:"old_image_tag,omitempty"`
	NewImageTag       string `json:"new_image_tag,omitempty"`
	OldChartVersion   string `json:"old_chart_version,omitempty"`
	NewChartVersion   string `json:"new_chart_version,omitempty"`
	ConfigChanged     bool   `json:"config_changed,omitempty"`
	DiffSummary       string `json:"diff_summary"`
	InitialGeneration int64  `json:"initial_generation,omitempty"`
}

type TrackedRelease struct {
	ID             string           `json:"id"`
	CommitSHA      string           `json:"commit_sha"`
	ShortSHA       string           `json:"short_sha"`
	Subject        string           `json:"subject"`
	Author         string           `json:"author,omitempty"`
	TriggeredBy    string           `json:"triggered_by,omitempty"`
	SourceURL      string           `json:"source_url,omitempty"`
	Cluster        string           `json:"cluster"`
	State          ReleaseState     `json:"state"`
	Services       []TrackedService `json:"services"`
	DetectedAt     time.Time        `json:"detected_at"`
	AppliedAt      time.Time        `json:"applied_at,omitempty"`
	ReportedAt     time.Time        `json:"reported_at,omitempty"`
	FastCheckDone  bool             `json:"fast_check_done,omitempty"`
	FastAlertSent  bool             `json:"fast_alert_sent,omitempty"`
	ApplyAlertSent bool             `json:"apply_alert_sent,omitempty"`
	SupersededBy   string           `json:"superseded_by,omitempty"`
	Outcome        string           `json:"outcome,omitempty"`
}

type KnownLogFamily struct {
	Cluster    string    `json:"cluster"`
	Namespace  string    `json:"namespace"`
	Service    string    `json:"service"`
	Signature  string    `json:"signature"`
	ErrorType  string    `json:"error_type"`
	Diagnostic string    `json:"diagnostic"`
	FirstSeen  time.Time `json:"first_seen"`
	LastSeen   time.Time `json:"last_seen"`
}

type PersistedState struct {
	Version          int                       `json:"version"`
	LastSeenSHA      string                    `json:"last_seen_sha"`
	Releases         []*TrackedRelease         `json:"releases"`
	KnownLogFamilies map[string]KnownLogFamily `json:"known_log_families"`
}

func loadState(path string) (PersistedState, error) {
	st := PersistedState{
		Version:          1,
		KnownLogFamilies: map[string]KnownLogFamily{},
	}
	if path == "" {
		return st, nil
	}
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return st, nil
	}
	if err != nil {
		return st, fmt.Errorf("read releases state %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return st, fmt.Errorf("parse releases state %s: %w", path, err)
	}
	if st.Version == 0 {
		st.Version = 1
	}
	if st.KnownLogFamilies == nil {
		st.KnownLogFamilies = map[string]KnownLogFamily{}
	}
	return st, nil
}

func saveState(path string, st PersistedState) error {
	if path == "" {
		return nil
	}
	st.Version = 1
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create releases state dir: %w", err)
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func pruneState(st *PersistedState, now time.Time, logRetention time.Duration) {
	if logRetention <= 0 {
		logRetention = 168 * time.Hour
	}
	for k, fam := range st.KnownLogFamilies {
		if now.Sub(fam.LastSeen) > logRetention {
			delete(st.KnownLogFamilies, k)
		}
	}
	kept := st.Releases[:0]
	for _, r := range st.Releases {
		if r.State == StateReported && !r.ReportedAt.IsZero() && now.Sub(r.ReportedAt) > 48*time.Hour {
			continue
		}
		kept = append(kept, r)
	}
	st.Releases = kept
}
