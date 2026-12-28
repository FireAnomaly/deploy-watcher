package engine

import (
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func (e *Engine) shadowIncident(inc model.Incident) bool {
	return e.cfg.Applications.Shadow && inc.RootCause.Watcher == "applications"
}

func (e *Engine) exportableIncidents(incidents []model.Incident) []model.Incident {
	if !e.cfg.Applications.Shadow {
		return incidents
	}
	firstShadow := -1
	for i, incident := range incidents {
		if e.shadowIncident(incident) {
			firstShadow = i
			break
		}
	}
	if firstShadow == -1 {
		return incidents
	}
	out := make([]model.Incident, 0, len(incidents)-1)
	out = append(out, incidents[:firstShadow]...)
	for _, inc := range incidents[firstShadow+1:] {
		if !e.shadowIncident(inc) {
			out = append(out, inc)
		}
	}
	return out
}

func (e *Engine) exportableReport(report model.Report) model.Report {
	return ReportForExport(e.cfg, report)
}

// ReportForExport excludes shadow observations from automatic push payloads and
// LLM requests. Interactive local reports retain the complete pilot evidence.
func ReportForExport(cfg config.Config, report model.Report) model.Report {
	if !cfg.Applications.Shadow {
		return report
	}
	visible := report
	visible.Findings = nil
	visible.Incidents = nil
	visible.Errors = nil
	visible.Checks = nil
	visible.Stats = model.ReportStats{}
	for _, finding := range report.Findings {
		if finding.Watcher == "applications" {
			continue
		}
		visible.Findings = append(visible.Findings, finding)
		switch finding.Severity {
		case model.SeverityCritical:
			visible.Stats.CriticalCount++
		case model.SeverityWarning:
			visible.Stats.WarningCount++
		case model.SeverityInfo:
			visible.Stats.InfoCount++
		}
	}
	for _, incident := range report.Incidents {
		if incident.RootCause.Watcher != "applications" {
			visible.Incidents = append(visible.Incidents, incident)
		}
	}
	for _, watcherErr := range report.Errors {
		if watcherErr.Watcher != "applications" {
			visible.Errors = append(visible.Errors, watcherErr)
		}
	}
	for _, check := range report.Checks {
		if check.Watcher != "applications" {
			visible.Checks = append(visible.Checks, check)
		}
	}
	visible.Stats.TotalFindings = len(visible.Findings)
	visible.Stats.TotalIncidents = len(visible.Incidents)
	visible.Stats.WatcherErrors = len(visible.Errors)
	return visible
}

// A first-seen warning must remain deliverable after the detector learns its
// family. Otherwise a failed first send would disappear on the next INFO scan.
func (e *Engine) retainUndeliveredApplications(incidents []model.Incident, findings []model.Finding) {
	if e.cfg.Applications.Shadow {
		return
	}
	var candidates []model.Incident
	for _, incident := range incidents {
		if incident.Category != model.CategoryApplication || incident.Severity.Rank() >= model.SeverityWarning.Rank() {
			continue
		}
		record, ok := e.state.Record(incident.Fingerprint)
		if ok && record.Active && record.DeliveryAttempted && record.Severity.Rank() >= model.SeverityWarning.Rank() {
			incident.Severity = record.Severity
			incident.RootCause.Severity = record.Severity
			candidates = append(candidates, incident)
		}
	}
	if len(candidates) == 0 {
		return
	}
	pending := make(map[string]model.Severity)
	for _, batch := range e.notificationBatches(candidates) {
		for _, incident := range batch.incidents {
			record, _ := e.state.Record(incident.Fingerprint)
			delivery, sent := record.Deliveries[batch.destination]
			if !sent || delivery.Revision != record.Revision {
				pending[incident.Fingerprint] = incident.Severity
			}
		}
	}
	for i := range incidents {
		severity, ok := pending[incidents[i].Fingerprint]
		if !ok {
			continue
		}
		incidents[i].Severity = severity
		incidents[i].RootCause.Severity = severity
		for j := range findings {
			if findings[j].Fingerprint == incidents[i].RootCause.Fingerprint {
				findings[j].Severity = severity
			}
		}
	}
}
