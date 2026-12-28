package applications

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/correlator"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

// Watcher observes only explicitly configured application targets. History holds
// hashes and timestamps, never source log lines or diagnostic samples.
type Watcher struct {
	cfg      config.Config
	arsenal  detect.Arsenal
	state    *correlator.StateStore
	statuses []model.CheckStatus
}

func New(cfg config.Config, arsenal detect.Arsenal, state *correlator.StateStore) *Watcher {
	if state == nil {
		state = &correlator.StateStore{}
	}
	if state.ApplicationFamilies == nil {
		state.ApplicationFamilies = make(map[string]correlator.ApplicationFamilyRecord)
	}
	return &Watcher{cfg: cfg, arsenal: arsenal, state: state}
}

func (w *Watcher) Name() string { return "applications" }

func (w *Watcher) Statuses() []model.CheckStatus {
	return append([]model.CheckStatus(nil), w.statuses...)
}

func (w *Watcher) Run(ctx context.Context, now time.Time) ([]model.Finding, []model.WatcherError) {
	w.statuses = nil
	mode := w.cfg.Applications.EffectiveMode()
	if mode == config.ModeOff {
		return nil, nil
	}
	for key, rec := range w.state.ApplicationFamilies {
		if now.Sub(rec.LastSeen) > w.cfg.Applications.HistoryRetention.Duration {
			delete(w.state.ApplicationFamilies, key)
		}
	}
	var findings []model.Finding
	var errors []model.WatcherError
	for _, target := range w.cfg.Applications.Services {
		status := model.CheckStatus{Watcher: w.Name(), Cluster: target.Cluster, Namespace: target.Namespace, Service: target.Name, Shadow: w.cfg.Applications.Shadow}
		query := fmt.Sprintf(`{cluster=%s,namespace=%s,service_name=%s,level=~"(?i)error|fatal|panic"}`, strconv.Quote(target.Cluster), strconv.Quote(target.Namespace), strconv.Quote(target.Name))
		// Do not include upstream error text: HTTP error bodies can contain raw
		// logs, query strings, credentials, or user data.
		var failures []string
		var entries []clients.LogEntry
		if w.arsenal.Loki == nil {
			failures = append(failures, "Loki client unavailable")
		} else {
			var err error
			entries, err = w.arsenal.Loki.QueryLogs(ctx, query, now.Add(-w.cfg.Applications.Window.Duration), now, w.cfg.Applications.MaxEntries+1)
			if err != nil {
				failures = append(failures, "Loki error query failed")
			} else if len(entries) > w.cfg.Applications.MaxEntries {
				failures = append(failures, "Loki entry limit exceeded; counts incomplete")
			}
		}
		if w.arsenal.Prometheus == nil {
			failures = append(failures, "Prometheus client unavailable")
		} else if len(target.Telemetry) == 0 {
			failures = append(failures, "independent telemetry not configured")
		} else {
			for _, check := range target.Telemetry {
				samples, err := w.arsenal.Prometheus.QueryInstant(ctx, check.Query, now)
				valid := err == nil && len(samples) > 0
				for _, sample := range samples {
					age := float64(now.UnixNano())/1e9 - sample.Value
					if math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) || age < 0 || age > check.MaxAge.Duration.Seconds() {
						valid = false
					}
				}
				if !valid {
					failures = append(failures, fmt.Sprintf("telemetry %s: timestamp missing, invalid, stale, or unavailable", clients.RedactTelemetry(check.Name)))
				}
			}
		}
		if len(failures) > 0 {
			// Do not return partial findings: even a lower-bound INFO would
			// deescalate an active WARNING in the delivery lifecycle.
			for key, rec := range w.state.ApplicationFamilies {
				if sameTarget(rec, target) {
					rec.AboveSince = time.Time{}
					w.state.ApplicationFamilies[key] = rec
				}
			}
			status.State, status.Reason = "unknown", strings.Join(failures, "; ")
			errors = append(errors, model.WatcherError{Watcher: w.Name(), Stage: target.Cluster + "/" + target.Namespace + "/" + target.Name, Error: clients.RedactTelemetry(status.Reason)})
			w.statuses = append(w.statuses, status)
			continue
		}
		families := make(map[string]*family)
		for _, entry := range entries {
			parsed := parseEntry(entry.Line)
			if excluded(target, parsed.errorType) {
				continue
			}
			key := model.ComputeFingerprint(w.Name(), target.Cluster, target.Namespace, target.Name, parsed.signature)
			f := families[key]
			if f == nil {
				f = &family{parsed: parsed}
				families[key] = f
			}
			f.count++
			if parsed.traceID != "" && len(f.traces) < 3 && !contains(f.traces, parsed.traceID) {
				f.traces = append(f.traces, parsed.traceID)
			}
		}
		// Successful absence or a below-threshold count breaks the hold.
		for key, rec := range w.state.ApplicationFamilies {
			if !sameTarget(rec, target) {
				continue
			}
			f := families[key]
			if f == nil || f.count < target.MinCount {
				rec.AboveSince = time.Time{}
				w.state.ApplicationFamilies[key] = rec
			}
		}
		keys := make([]string, 0, len(families))
		for key := range families {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			f := families[key]
			rec, known := w.state.ApplicationFamilies[key]
			severity, reason := model.SeverityInfo, "new=false; known family below sustained threshold"
			if !known {
				severity, reason = model.SeverityWarning, "new=true; new error family"
			}
			if !known {
				rec = correlator.ApplicationFamilyRecord{Cluster: target.Cluster, Namespace: target.Namespace, Service: target.Name, FirstSeen: now}
			}
			gap := w.cfg.Agent.Interval.Duration * 2
			if gap <= 0 {
				gap = w.cfg.Applications.Window.Duration
			}
			if now.Before(rec.LastSeen) || now.Sub(rec.LastSeen) > gap {
				rec.AboveSince = time.Time{}
			}
			spikeMin := max(target.MinCount, w.cfg.Applications.SpikeMinCount)
			isSpike := known && w.cfg.Applications.SpikeMultiplier > 0 && f.count >= spikeMin && rec.BaselineCount > 0 && float64(f.count) >= rec.BaselineCount*w.cfg.Applications.SpikeMultiplier
			if isSpike {
				severity = model.SeverityWarning
				reason = fmt.Sprintf("new=false; spike %.1fx over baseline (%.1f -> %d)", float64(f.count)/rec.BaselineCount, rec.BaselineCount, f.count)
			} else if f.count >= target.MinCount {
				if rec.AboveSince.IsZero() {
					rec.AboveSince = now
				}
				if now.Sub(rec.AboveSince) >= target.For.Duration && w.cfg.Applications.ShouldAlertOnKnownSteady() {
					severity, reason = model.SeverityWarning, "new="+strconv.FormatBool(!known)+"; sustained count threshold"
				}
			}
			if rec.Samples == 0 || rec.BaselineCount <= 0 {
				rec.BaselineCount = float64(f.count)
			} else if !isSpike {
				rec.BaselineCount = 0.75*rec.BaselineCount + 0.25*float64(f.count)
			}
			rec.Samples++
			rec.LastSeen = now
			w.state.ApplicationFamilies[key] = rec
			details := map[string]string{"error_type": f.parsed.errorType, "count": strconv.Itoa(f.count), "window": w.cfg.Applications.Window.Duration.String(), "reason": reason, "complete": "true", "new": strconv.FormatBool(!known)}
			if len(f.traces) > 0 {
				details["trace_ids"] = strings.Join(f.traces, ", ")
			}
			for k, v := range f.parsed.fields {
				details[k] = v
			}
			url := ""
			if w.arsenal.Loki != nil {
				url = w.arsenal.Loki.ExploreURL(query, w.cfg.Applications.Window.Duration)
			}
			finding := model.Finding{Fingerprint: key, Watcher: w.Name(), Category: model.CategoryApplication, Severity: severity, DigestOnly: mode == config.ModeDigest, Cluster: target.Cluster, Namespace: target.Namespace, Service: target.Name, Resource: "family/" + key, Title: "Application error family: " + f.parsed.errorType, Summary: fmt.Sprintf("%s: %d observations in %s; %s", target.Name, f.count, w.cfg.Applications.Window.Duration, reason), DetectedAt: now, Evidence: []model.Evidence{{Signal: "loki", Samples: []string{f.parsed.diagnostic}, URL: url, Details: details}}}
			finding.EnsureIDs()
			findings = append(findings, finding)
		}
		if len(families) > 0 {
			status.State, status.Reason = "firing", "application error families observed"
		} else {
			status.State, status.Reason = "healthy", "complete error query empty; independent telemetry fresh"
		}
		w.statuses = append(w.statuses, status)
	}
	return findings, errors
}

type family struct {
	parsed parsedEntry
	count  int
	traces []string
}

func sameTarget(rec correlator.ApplicationFamilyRecord, target config.ApplicationService) bool {
	return rec.Cluster == target.Cluster && rec.Namespace == target.Namespace && rec.Service == target.Name
}

func excluded(target config.ApplicationService, errorType string) bool {
	for _, exclusion := range target.Exclusions {
		if strings.TrimSpace(exclusion.Reason) != "" && normalizeType(exclusion.Type) == errorType {
			return true
		}
	}
	return false
}

func contains(values []string, value string) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}
