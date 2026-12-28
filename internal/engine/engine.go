package engine

import (
	"context"
	"fmt"
	"github.com/FireAnomaly/deploy-watcher/internal/board"
	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/correlator"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/detect/applications"
	"github.com/FireAnomaly/deploy-watcher/internal/detect/infra"
	"github.com/FireAnomaly/deploy-watcher/internal/digest"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
	"github.com/FireAnomaly/deploy-watcher/internal/notify"
	"github.com/FireAnomaly/deploy-watcher/internal/releases"
	"log"
	"sort"
	"strings"
	"sync"
	"time"
)

type Engine struct {
	cfg       config.Config
	arsenal   detect.Arsenal
	detectors []detect.Detector
	state     *correlator.StateStore
	verbose   bool
}

// Bot commands and its watch loop construct separate engines. Application scans
// persist history even without push: serialize writers and refresh their state.
// Sharing a state file across processes remains unsupported.
var applicationScanMu sync.Mutex

func BuildArsenal(cfg config.Config) detect.Arsenal {
	timeout := cfg.Grafana.Timeout.Duration
	ars := detect.Arsenal{
		Grafana: clients.NewGrafanaClient(cfg.Grafana.URL, cfg.Grafana.Token, timeout),
		Prometheus: clients.NewPrometheusClient(
			cfg.Grafana.URL,
			cfg.Direct.VictoriaMetricsURL,
			cfg.Grafana.Datasources.PrometheusUID,
			cfg.Grafana.Token,
			timeout,
		),
		Loki: clients.NewLokiClient(
			cfg.Grafana.URL,
			cfg.Direct.LokiURL,
			cfg.Grafana.Datasources.LokiUID,
			cfg.Grafana.Token,
			timeout,
		),
		Tempo: clients.NewTempoClient(
			cfg.Grafana.URL,
			cfg.Direct.TempoURL,
			cfg.Grafana.Datasources.TempoUID,
			cfg.Grafana.Token,
			timeout,
		),
		Pyroscope: clients.NewPyroscopeClient(
			cfg.Grafana.URL,
			cfg.Direct.PyroscopeURL,
			cfg.Grafana.Datasources.PyroscopeUID,
			cfg.Grafana.Token,
			timeout,
		),
		Helm: clients.NewHelmClient(timeout),
	}
	if cfg.OpenRouter.Enabled {
		ars.OpenRouter = clients.NewOpenRouterClientWithReferer(
			cfg.OpenRouter.APIKey,
			cfg.OpenRouter.BaseURL,
			cfg.OpenRouter.Model,
			cfg.OpenRouter.HTTPReferer,
			cfg.OpenRouter.Timeout.Duration,
			cfg.OpenRouter.MaxTokens,
			cfg.OpenRouter.IncludeEvidenceSamples,
		)
	}
	if cfg.Telegram.BotToken != "" {
		pollTO := cfg.Telegram.PollTimeout.Duration
		if pollTO <= 0 {
			pollTO = 25 * time.Second
		}
		ars.Telegram = clients.NewTelegramClient(
			cfg.Telegram.BotToken,
			cfg.Telegram.APIURL,
			cfg.Telegram.TGProxyURL,
			pollTO+15*time.Second,
		)
		ars.Telegram.SetRichMessagesEnabled(cfg.Telegram.RichMessages)
	}
	return ars
}

func New(cfg config.Config, arsenal detect.Arsenal, selectedWatchers []string) (*Engine, error) {
	st, err := correlator.LoadState(cfg.Agent.StateFile)
	if err != nil {
		return nil, fmt.Errorf("load notification state: %w", err)
	}
	all := map[string]detect.Detector{
		"helm":         infra.NewHelmWatcher(cfg, arsenal),
		"degradation":  infra.NewDegradationWatcher(cfg, arsenal),
		"connections":  infra.NewConnectionSpikeWatcher(cfg, arsenal),
		"applications": applications.New(cfg, arsenal, st),
	}

	var active []detect.Detector
	if len(selectedWatchers) == 0 {
		for _, name := range []string{"helm", "degradation", "connections", "applications"} {
			active = append(active, all[name])
		}
	} else {
		for _, name := range selectedWatchers {
			w, ok := all[name]
			if !ok {
				return nil, fmt.Errorf("unknown watcher %q", name)
			}
			active = append(active, w)
		}
	}

	return &Engine{
		cfg:       cfg,
		arsenal:   arsenal,
		detectors: active,
		state:     st,
	}, nil
}

func (e *Engine) SetVerbose(v bool) {
	e.verbose = v
}

// AckIncident suppresses reminders for the incident's current occurrence.
// Serialized with the scan's state reload so an ack cannot be lost between
// LoadState and ReplaceFrom.
func (e *Engine) AckIncident(fingerprint string) (bool, error) {
	applicationScanMu.Lock()
	defer applicationScanMu.Unlock()
	return e.state.Ack(fingerprint)
}

// SilenceIncident suppresses the incident until the given time.
func (e *Engine) SilenceIncident(fingerprint string, until time.Time) (bool, error) {
	applicationScanMu.Lock()
	defer applicationScanMu.Unlock()
	return e.state.Silence(fingerprint, until)
}

func (e *Engine) RunOnce(ctx context.Context, now time.Time, doNotify bool) (model.Report, []model.Incident) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if e.cfg.Applications.Enabled && strings.TrimSpace(e.cfg.Agent.StateFile) != "" {
		applicationScanMu.Lock()
		defer applicationScanMu.Unlock()
		latest, err := correlator.LoadState(e.cfg.Agent.StateFile)
		if err != nil {
			return model.Report{
				GeneratedAt: now,
				Errors:      []model.WatcherError{{Watcher: "engine", Stage: "load_state", Error: err.Error()}},
				Stats:       model.ReportStats{WatcherErrors: 1},
			}, nil
		}
		// Detectors retain this pointer, not a stale map snapshot.
		e.state.ReplaceFrom(latest)
	}
	started := time.Now()
	wNames := make([]string, 0, len(e.detectors))
	for _, detector := range e.detectors {
		wNames = append(wNames, detector.Name())
	}
	if e.verbose {
		log.Printf("engine: starting scan watchers=[%s] clusters=[%s]", strings.Join(wNames, ","), strings.Join(e.cfg.Agent.Clusters, ","))
	}

	trackState := doNotify
	for _, detector := range e.detectors {
		if detector.Name() == "applications" && e.cfg.Applications.Enabled {
			trackState = true
		}
	}

	scanner := detect.Scanner{Detectors: e.detectors}
	if e.verbose {
		scanner.Notify = func(detection detect.Detection) {
			log.Printf("detector/%s: finished in %dms (findings=%d errors=%d)", detection.Detector, detection.Duration.Milliseconds(), len(detection.Findings), len(detection.Errors))
			for _, we := range detection.Errors {
				log.Printf("detector/%s error [%s]: %s", detection.Detector, we.Stage, we.Error)
			}
		}
	}
	scan := scanner.Scan(ctx, now)
	findings := scan.Findings()
	wErrs := scan.Errors()
	if scan.Err != nil {
		wErrs = append(wErrs, model.WatcherError{Watcher: "engine", Stage: "scan", Error: scan.Err.Error()})
	}
	checks := scan.Checks()

	errorsByWatcher := make(map[string][]model.WatcherError)
	for _, err := range wErrs {
		errorsByWatcher[err.Watcher] = append(errorsByWatcher[err.Watcher], err)
	}
	for _, name := range wNames {
		errs := errorsByWatcher[name]
		if len(errs) == 0 {
			continue
		}
		samples := make([]string, 0, len(errs))
		for _, err := range errs {
			samples = append(samples, fmt.Sprintf("%s: %s", err.Stage, err.Error))
		}
		findings = append(findings, model.Finding{
			Watcher:     name,
			Category:    model.CategoryObservability,
			Severity:    model.SeverityWarning,
			Resource:    "watcher/" + name + "/" + strings.Join(e.cfg.Agent.Clusters, ","),
			Title:       "Monitoring check incomplete: " + name,
			Summary:     fmt.Sprintf("%d operation(s) failed; absence of findings does not imply healthy infrastructure", len(errs)),
			Remediation: "Restore access to the data sources or correct failing queries; inspect watcher errors",
			Evidence:    []model.Evidence{{Signal: "endministator", Samples: samples}},
			DetectedAt:  now,
		})
	}

	sort.Slice(findings, func(i, j int) bool {
		if findings[i].Severity.Rank() != findings[j].Severity.Rank() {
			return findings[i].Severity.Rank() > findings[j].Severity.Rank()
		}
		return findings[i].Title < findings[j].Title
	})

	incidents := correlator.Correlate(findings)
	e.retainUndeliveredApplications(incidents, findings)
	if e.verbose {
		log.Printf("engine: correlated %d findings -> %d incidents", len(findings), len(incidents))
	}
	var batches []notificationBatch
	var toNotify []model.Incident
	if trackState {
		e.state.Observe(incidents, now, scan.Completed(), e.cfg.Agent.Clusters)
		if doNotify {
			batches = e.pendingNotifications(incidents, now)
			seen := map[string]bool{}
			for _, batch := range batches {
				for _, inc := range batch.incidents {
					if !seen[inc.Fingerprint] {
						seen[inc.Fingerprint] = true
						toNotify = append(toNotify, inc)
					}
				}
			}
		}
	}

	llmIncidents := e.exportableIncidents(incidents)
	if doNotify {
		llmIncidents = e.exportableIncidents(toNotify)
	}
	needLLM := len(llmIncidents) > 0 && (!doNotify || hasAlertableIncident(toNotify))
	aiStatus := "disabled (set openrouter.enabled=true and OPENROUTER_API_KEY)"
	var aiSummary string
	if e.arsenal.OpenRouter != nil {
		aiStatus = fmt.Sprintf("enabled (model=%s, base_url=%s)", e.arsenal.OpenRouter.Model(), e.arsenal.OpenRouter.BaseURL())
		if needLLM {
			if e.verbose {
				log.Printf("openrouter: analyzing incidents (model=%s base_url=%s)", e.arsenal.OpenRouter.Model(), e.arsenal.OpenRouter.BaseURL())
			}
			aiStart := time.Now()
			var llmErrs []model.WatcherError
			if doNotify {
				// Even per-incident notes can reference other incidents in a prompt.
				// Analyze each distinct pending destination scope, reusing exact sets.
				analyzed := make(map[string]int, len(batches))
				scopeKey := incidentSetKey(llmIncidents)
				for i := range batches {
					if batches[i].kind == "grafana" {
						// Annotations contain observed titles/summaries, not AI output.
						continue
					}
					key := incidentSetKey(batches[i].incidents)
					if previous, ok := analyzed[key]; ok {
						batches[i].aiSummary = batches[previous].aiSummary
						copyIncidentAnalysis(batches[i].incidents, batches[previous].incidents)
						continue
					}
					analyzed[key] = i
					var errs []model.WatcherError
					batches[i].aiSummary, errs = e.enrichIncidentsWithLLM(ctx, batches[i].incidents)
					llmErrs = append(llmErrs, errs...)
					copyIncidentAnalysis(incidents, batches[i].incidents)
					if key == scopeKey {
						aiSummary = batches[i].aiSummary
					}
				}
			} else {
				aiSummary, llmErrs = e.enrichIncidentsWithLLM(ctx, llmIncidents)
				copyIncidentAnalysis(incidents, llmIncidents)
			}
			wErrs = append(wErrs, llmErrs...)
			if e.verbose {
				if len(llmErrs) > 0 {
					log.Printf("openrouter: failed in %dms: %s", time.Since(aiStart).Milliseconds(), llmErrs[0].Error)
				} else {
					log.Printf("openrouter: finished in %dms (summary_chars=%d)", time.Since(aiStart).Milliseconds(), len(aiSummary))
				}
			}
		}
	}

	var stats model.ReportStats
	stats.TotalFindings = len(findings)
	stats.TotalIncidents = len(incidents)
	stats.WatcherErrors = len(wErrs)
	for _, f := range findings {
		switch f.Severity {
		case model.SeverityCritical:
			stats.CriticalCount++
		case model.SeverityWarning:
			stats.WarningCount++
		case model.SeverityInfo:
			stats.InfoCount++
		}
	}

	report := model.Report{
		GeneratedAt: now,
		DurationMs:  time.Since(started).Milliseconds(),
		Clusters:    e.cfg.Agent.Clusters,
		Watchers:    wNames,
		AIStatus:    aiStatus,
		AISummary:   aiSummary,
		Findings:    findings,
		Incidents:   incidents,
		Errors:      wErrs,
		Checks:      checks,
		Stats:       stats,
	}

	var delivered []model.Incident
	if len(batches) > 0 {
		seen := map[string]bool{}
		acknowledge := func(batch notificationBatch, sent []model.Incident) {
			e.state.MarkDelivered(sent, batch.destination, now)
			for _, inc := range sent {
				if !seen[inc.Fingerprint] {
					seen[inc.Fingerprint] = true
					delivered = append(delivered, inc)
				}
			}
		}
		for _, batch := range batches {
			fps := make([]string, 0, len(batch.incidents))
			for i := range batch.incidents {
				fps = append(fps, batch.incidents[i].Fingerprint)
			}
			e.state.MarkAttempted(fps)
			payloadReport := notificationReport(report, batch)
			var err error
			switch batch.kind {
			case "webhook":
				err = notify.SendWebhook(ctx, e.cfg.Notify, payloadReport, batch.incidents)
			case "telegram":
				markup := notify.AlertKeyboard(batch.incidents)
				err = e.arsenal.Telegram.SendAlert(ctx, e.cfg.Telegram.ChatID, batch.threadID,
					notify.RenderTelegramAlertsRich(payloadReport, batch.incidents),
					notify.RenderTelegramAlerts(payloadReport, batch.incidents),
					markup)
			case "grafana":
				for _, inc := range batch.incidents {
					if annotationErr := e.arsenal.Grafana.CreateAnnotation(ctx, fmt.Sprintf("[endministator] %s: %s", inc.Title, inc.Summary), []string{"endministator", string(inc.Category), inc.Cluster}, now); annotationErr != nil {
						report.Errors = append(report.Errors, model.WatcherError{Watcher: "engine", Stage: "grafana_notify", Error: annotationErr.Error()})
					} else {
						acknowledge(batch, []model.Incident{inc})
					}
				}
				continue
			}
			if err != nil {
				report.Errors = append(report.Errors, model.WatcherError{Watcher: "engine", Stage: batch.kind + "_notify", Error: err.Error()})
			} else {
				acknowledge(batch, batch.incidents)
			}
		}
	}
	if trackState {
		if err := e.state.Save(); err != nil {
			report.Errors = append(report.Errors, model.WatcherError{Watcher: "engine", Stage: "save_state", Error: err.Error()})
		}
	}
	report.Stats.WatcherErrors = len(report.Errors)
	report.DurationMs = time.Since(started).Milliseconds()
	if e.verbose {
		log.Printf("engine: scan completed in %dms (incidents=%d crit=%d warn=%d info=%d errors=%d)",
			report.DurationMs, report.Stats.TotalIncidents, report.Stats.CriticalCount, report.Stats.WarningCount, report.Stats.InfoCount, len(report.Errors))
	}
	return report, delivered
}
func (e *Engine) enrichIncidentsWithLLM(ctx context.Context, incidents []model.Incident) (string, []model.WatcherError) {
	summary, perInc, err := e.arsenal.OpenRouter.AnalyzeReport(ctx, incidents)
	if err != nil {
		return "", []model.WatcherError{{
			Watcher: "openrouter",
			Stage:   "analyze_report",
			Error:   err.Error(),
		}}
	}
	for i := range incidents {
		if note, ok := perInc[incidents[i].ID]; ok && note != "" {
			incidents[i].LLMAnalysis = note
		}
	}
	return summary, nil
}

type notificationBatch struct {
	destination string
	kind        string
	threadID    string
	incidents   []model.Incident
	aiSummary   string
}

func incidentSetKey(incidents []model.Incident) string {
	fingerprints := make([]string, 0, len(incidents))
	for _, inc := range incidents {
		fingerprints = append(fingerprints, inc.Fingerprint)
	}
	sort.Strings(fingerprints)
	return strings.Join(fingerprints, ",")
}

func copyIncidentAnalysis(dst, src []model.Incident) {
	notes := make(map[string]string, len(src))
	for _, inc := range src {
		notes[inc.Fingerprint] = inc.LLMAnalysis
	}
	for i := range dst {
		if note, ok := notes[dst[i].Fingerprint]; ok {
			dst[i].LLMAnalysis = note
		}
	}
}

// Push metadata and AI output share the same scope as the delivered incidents.
// Interactive reports keep their full findings, checks and watcher errors.
func notificationReport(report model.Report, batch notificationBatch) model.Report {
	scoped := model.Report{
		GeneratedAt: report.GeneratedAt,
		DurationMs:  report.DurationMs,
		AIStatus:    report.AIStatus,
		AISummary:   batch.aiSummary,
		Incidents:   batch.incidents,
	}
	clusters := make(map[string]bool)
	watchers := make(map[string]bool)
	for _, inc := range batch.incidents {
		if inc.Cluster != "" && !clusters[inc.Cluster] {
			clusters[inc.Cluster] = true
			scoped.Clusters = append(scoped.Clusters, inc.Cluster)
		}
		scoped.Findings = append(scoped.Findings, inc.RootCause)
		scoped.Findings = append(scoped.Findings, inc.Impacted...)
	}
	for _, finding := range scoped.Findings {
		if finding.Watcher != "" && !watchers[finding.Watcher] {
			watchers[finding.Watcher] = true
			scoped.Watchers = append(scoped.Watchers, finding.Watcher)
		}
		switch finding.Severity {
		case model.SeverityCritical:
			scoped.Stats.CriticalCount++
		case model.SeverityWarning:
			scoped.Stats.WarningCount++
		case model.SeverityInfo:
			scoped.Stats.InfoCount++
		}
	}
	scoped.Stats.TotalFindings = len(scoped.Findings)
	scoped.Stats.TotalIncidents = len(scoped.Incidents)
	return scoped
}

func (e *Engine) notificationBatches(incidents []model.Incident) []notificationBatch {
	var batches []notificationBatch
	webhook := notificationBatch{
		kind:        "webhook",
		destination: "webhook:" + model.ComputeFingerprint(e.cfg.Notify.WebhookURL),
	}
	annotations := notificationBatch{
		kind:        "grafana",
		destination: "grafana:" + model.ComputeFingerprint(e.cfg.Grafana.URL),
	}
	byThread := map[string][]model.Incident{}
	for _, inc := range incidents {
		if e.shadowIncident(inc) {
			continue
		}
		if !inc.NotificationEligible(e.cfg.Notify.IncludeMaintenance) {
			continue
		}
		if strings.TrimSpace(e.cfg.Notify.WebhookURL) != "" {
			webhook.incidents = append(webhook.incidents, inc)
		}
		if e.arsenal.Telegram != nil && e.arsenal.Telegram.ConfiguredForPush(e.cfg.Telegram.ChatID) {
			tid := e.cfg.Telegram.ThreadID
			if mapped := e.cfg.Telegram.ThreadIDs[string(inc.Category)]; mapped != "" {
				tid = mapped
			}
			byThread[tid] = append(byThread[tid], inc)
		}
		if e.cfg.Notify.GrafanaAnnotateIncident && e.arsenal.Grafana != nil && inc.Severity == model.SeverityCritical {
			annotations.incidents = append(annotations.incidents, inc)
		}
	}
	batches = append(batches, webhook, annotations)
	threads := make([]string, 0, len(byThread))
	for tid := range byThread {
		threads = append(threads, tid)
	}
	sort.Strings(threads)
	for _, tid := range threads {
		batches = append(batches, notificationBatch{
			kind:        "telegram",
			threadID:    tid,
			destination: "telegram:" + model.ComputeFingerprint(e.cfg.Telegram.APIURL, e.cfg.Telegram.TGProxyURL, e.cfg.Telegram.ChatID, tid),
			incidents:   byThread[tid],
		})
	}
	return batches
}

func (e *Engine) pendingNotifications(incidents []model.Incident, now time.Time) []notificationBatch {
	batches := e.notificationBatches(incidents)
	pending := batches[:0]
	for _, batch := range batches {
		batch.incidents = e.state.Pending(batch.incidents, batch.destination, now, e.cfg.Agent.Cooldown.Duration)
		if len(batch.incidents) > 0 {
			pending = append(pending, batch)
		}
	}
	return pending
}

func hasAlertableIncident(incidents []model.Incident) bool {
	for _, inc := range incidents {
		if inc.Severity == model.SeverityWarning || inc.Severity == model.SeverityCritical {
			return true
		}
	}
	return false
}

func (e *Engine) Watch(ctx context.Context, onTick func(report model.Report, notified []model.Incident)) {
	interval := e.cfg.Agent.Interval.Duration
	if interval <= 0 {
		interval = 2 * time.Minute
	}
	digestInterval := e.cfg.Digest.Interval.Duration
	if digestInterval <= 0 {
		digestInterval = time.Hour
	}
	// Do not send a digest immediately after every process restart: restarts
	// would multiply the heavy Loki aggregate/sample queries and can coincide
	// with monitoring-VM memory pressure. The first digest follows one full
	// interval; the board still updates on the first scan.
	var nextDigest time.Time
	if e.cfg.Digest.Enabled {
		nextDigest = time.Now().UTC().Add(digestInterval)
	}
	boardInterval := e.cfg.Deployments.Interval.Duration
	if boardInterval <= 0 {
		boardInterval = 2 * time.Minute
	}
	var deployBoard *board.Board
	var nextBoard time.Time
	if e.cfg.Deployments.Enabled && e.arsenal.Telegram != nil {
		deployBoard = board.New(e.cfg, e.arsenal.Telegram)
		nextBoard = time.Now().UTC()
	}
	var releaseTracker *releases.Tracker
	if e.cfg.Releases.Enabled {
		releaseTracker = releases.NewTracker(e.cfg, e.arsenal)
	}
	helmWatcher := infra.NewHelmWatcher(e.cfg, e.arsenal)

	tick := func() {
		now := time.Now().UTC()
		report, notified := e.RunOnce(ctx, now, true)
		if releaseTracker != nil {
			res, rErr := releaseTracker.Step(ctx, now)
			if rErr != nil {
				log.Printf("releases tracker error: %v", rErr)
			} else if res.Detected > 0 || res.Applied > 0 || res.Reported > 0 || res.Alerts > 0 {
				log.Printf("releases: detected=%d applied=%d reported=%d alerts=%d active=%d",
					res.Detected, res.Applied, res.Reported, res.Alerts, res.ActiveCnt)
			}
		}
		if digest.ShouldSendWeeklyHelm(e.cfg, now) && e.arsenal.Telegram != nil {
			go func(now time.Time) {
				if err := digest.SendWeeklyHelm(ctx, e.cfg, helmWatcher, e.arsenal.Telegram, now); err != nil {
					log.Printf("weekly helm digest failed: %v", err)
				}
			}(now)
		}
		if deployBoard != nil && !nextBoard.IsZero() && !now.Before(nextBoard) {
			if err := deployBoard.Update(ctx, report, now); err != nil {
				log.Printf("deploy board update failed: %v", err)
				report.Errors = append(report.Errors, model.WatcherError{Watcher: "engine", Stage: "deployments_board", Error: err.Error()})
			} else {
				nextBoard = now.Add(boardInterval)
				log.Printf("deploy board updated")
			}
			report.Stats.WatcherErrors = len(report.Errors)
		}
		if !nextDigest.IsZero() && !now.Before(nextDigest) {
			// Digest includes an optional LLM analysis that can take a minute.
			// Run it off the scan loop so the pinned board and the next scan are
			// not delayed by the model.
			nextDigest = now.Add(digestInterval)
			go func(report model.Report, now time.Time) {
				if err := digest.Send(ctx, e.cfg, e.arsenal.Loki, e.arsenal.Telegram, e.arsenal.OpenRouter, report, now); err != nil {
					log.Printf("digest delivery failed: %v", err)
				}
			}(report, now)
		}
		if onTick != nil {
			onTick(report, notified)
		}
	}

	tick()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tick()
		}
	}
}
