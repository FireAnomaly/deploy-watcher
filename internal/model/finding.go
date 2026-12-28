package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

func (s Severity) Rank() int {
	switch s {
	case SeverityCritical:
		return 3
	case SeverityWarning:
		return 2
	case SeverityInfo:
		return 1
	default:
		return 0
	}
}

func MaxSeverity(a, b Severity) Severity {
	if b.Rank() > a.Rank() {
		return b
	}
	return a
}

type Category string

const (
	CategoryHelm          Category = "helm"
	CategoryDegradation   Category = "degradation"
	CategoryConnection    Category = "connection"
	CategoryApplication   Category = "application"
	CategoryObservability Category = "observability"
	CategoryAlerting      Category = "alerting"
)

type Evidence struct {
	Signal        string            `json:"signal"` // prometheus | loki | tempo | pyroscope | helm_repo | oci_registry | gitops | grafana
	Query         string            `json:"query,omitempty"`
	Metric        string            `json:"metric,omitempty"`
	CurrentValue  *float64          `json:"current_value,omitempty"`
	BaselineValue *float64          `json:"baseline_value,omitempty"`
	Unit          string            `json:"unit,omitempty"`
	Samples       []string          `json:"samples,omitempty"`
	URL           string            `json:"url,omitempty"`
	Details       map[string]string `json:"details,omitempty"`
}

type Finding struct {
	ID            string            `json:"id"`
	Fingerprint   string            `json:"fingerprint"`
	Watcher       string            `json:"watcher"`
	Category      Category          `json:"category"`
	Severity      Severity          `json:"severity"`
	Cluster       string            `json:"cluster,omitempty"`
	Namespace     string            `json:"namespace,omitempty"`
	Service       string            `json:"service,omitempty"`
	Resource      string            `json:"resource,omitempty"`
	Title         string            `json:"title"`
	Summary       string            `json:"summary"`
	Remediation   string            `json:"remediation,omitempty"`
	RootCauseKey  string            `json:"root_cause_key,omitempty"`
	AffectedByKey string            `json:"affected_by_key,omitempty"`
	Labels        map[string]string `json:"labels,omitempty"`
	Evidence      []Evidence        `json:"evidence,omitempty"`
	DetectedAt    time.Time         `json:"detected_at"`
	// Maintenance findings remain reportable but require explicit push opt-in.
	Maintenance bool `json:"maintenance,omitempty"`
	// DigestOnly suppresses realtime push notifications while keeping the finding in reports and digests.
	DigestOnly bool `json:"digest_only,omitempty"`
	// HoldFor requires sustained successful observations before warning delivery.
	HoldFor time.Duration `json:"hold_for,omitempty"`
}

// ComputeFingerprint builds a stable identifier from immutable identity fields
// so recurring checks produce identical fingerprints for deduplication/cooldown.
func ComputeFingerprint(parts ...string) string {
	h := sha256.New()
	for i, p := range parts {
		if i > 0 {
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte(strings.TrimSpace(p)))
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:8])
}

func (f *Finding) EnsureIDs() {
	if f.Fingerprint == "" {
		f.Fingerprint = ComputeFingerprint(
			f.Watcher,
			string(f.Category),
			f.Cluster,
			f.Namespace,
			f.Service,
			f.Resource,
			f.Title,
		)
	}
	if f.ID == "" {
		f.ID = fmt.Sprintf("%s-%s", f.Watcher, f.Fingerprint)
	}
}

type Incident struct {
	ID           string    `json:"id"`
	Fingerprint  string    `json:"fingerprint"`
	Severity     Severity  `json:"severity"`
	Category     Category  `json:"category"`
	Cluster      string    `json:"cluster,omitempty"`
	Title        string    `json:"title"`
	Summary      string    `json:"summary"`
	RootCause    Finding   `json:"root_cause"`
	Impacted     []Finding `json:"impacted,omitempty"`
	FirstSeen    time.Time `json:"first_seen"`
	LastSeen     time.Time `json:"last_seen"`
	Occurrences  int       `json:"occurrences"`
	ExploreLinks []string  `json:"explore_links,omitempty"`
	LLMAnalysis  string    `json:"llm_analysis,omitempty"`
}

// NotificationEligible separates maintenance and digest-only policy from incident visibility.
func (inc Incident) NotificationEligible(includeMaintenance bool) bool {
	if inc.Severity.Rank() < SeverityWarning.Rank() {
		return false
	}
	if !inc.RootCause.DigestOnly && (includeMaintenance || !inc.RootCause.Maintenance) {
		return true
	}
	for _, finding := range inc.Impacted {
		if !finding.DigestOnly && (includeMaintenance || !finding.Maintenance) && finding.Severity.Rank() >= SeverityWarning.Rank() {
			return true
		}
	}
	return false
}

// NotificationHoldFor never delays a confirmed critical fault or an immediate
// independently actionable symptom correlated beneath a held warning.
func (inc Incident) NotificationHoldFor() time.Duration {
	if inc.Severity == SeverityCritical {
		return 0
	}
	hold := inc.RootCause.HoldFor
	for _, finding := range inc.Impacted {
		if !finding.DigestOnly && !finding.Maintenance && finding.Severity.Rank() >= SeverityWarning.Rank() && finding.HoldFor < hold {
			hold = finding.HoldFor
		}
	}
	return hold
}

type WatcherError struct {
	Watcher string `json:"watcher"`
	Stage   string `json:"stage"`
	Error   string `json:"error"`
}

type ReportStats struct {
	TotalFindings  int `json:"total_findings"`
	CriticalCount  int `json:"critical_count"`
	WarningCount   int `json:"warning_count"`
	InfoCount      int `json:"info_count"`
	TotalIncidents int `json:"total_incidents"`
	WatcherErrors  int `json:"watcher_errors"`
}

// CheckStatus describes an explicit observation contract, not inferred health
// from an empty error query. Unknown checks cannot establish recovery.
type CheckStatus struct {
	Watcher   string `json:"watcher"`
	Cluster   string `json:"cluster"`
	Namespace string `json:"namespace"`
	Service   string `json:"service"`
	State     string `json:"state"` // healthy | firing | unknown
	Reason    string `json:"reason,omitempty"`
	Shadow    bool   `json:"shadow"`
}

type Report struct {
	GeneratedAt time.Time      `json:"generated_at"`
	DurationMs  int64          `json:"duration_ms"`
	Clusters    []string       `json:"clusters"`
	Watchers    []string       `json:"watchers"`
	AIStatus    string         `json:"ai_status,omitempty"`
	AISummary   string         `json:"ai_summary,omitempty"`
	Findings    []Finding      `json:"findings"`
	Incidents   []Incident     `json:"incidents"`
	Errors      []WatcherError `json:"errors,omitempty"`
	Checks      []CheckStatus  `json:"checks,omitempty"`
	Stats       ReportStats    `json:"stats"`
}
