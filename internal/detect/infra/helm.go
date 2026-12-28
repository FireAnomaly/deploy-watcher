package infra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
	"github.com/FireAnomaly/deploy-watcher/internal/semver"
)

// gitopsLoadMu serializes managed checkout updates with manifest scans, so a
// concurrent bot command cannot read files while another scan resets the cache.
var gitopsLoadMu sync.Mutex

type HelmWatcher struct {
	cfg     config.Config
	arsenal detect.Arsenal

	mu sync.Mutex
	// falseSince tracks the first scan an object was seen not-ready, so a
	// transient that never recovers escalates to critical after escalate_after.
	falseSince map[string]time.Time
}

func NewHelmWatcher(cfg config.Config, arsenal detect.Arsenal) *HelmWatcher {
	return &HelmWatcher{cfg: cfg, arsenal: arsenal, falseSince: map[string]time.Time{}}
}

func (w *HelmWatcher) Name() string {
	return "helm"
}

type fluxObject struct {
	Cluster              string
	Kind                 string
	Namespace            string
	Name                 string
	Ready                string
	Suspended            bool
	Revision             string
	ChartName            string
	ChartVersion         string
	ChartSourceName      string
	ChartSourceNamespace string
	ImageTag             string
	URL                  string
}

func (w *HelmWatcher) Run(ctx context.Context, now time.Time) ([]model.Finding, []model.WatcherError) {
	var findings []model.Finding
	var errs []model.WatcherError

	mode := w.cfg.Helm.EffectiveMode()
	if mode == config.ModeOff {
		return nil, nil
	}

	// 1. Fetch Flux / Helm metrics from VictoriaMetrics/Prometheus.
	gotkSamples, err := w.arsenal.Prometheus.QueryInstant(ctx, "gotk_resource_info", now)
	if err != nil {
		errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "query_gotk_resource_info", Error: err.Error()})
		return findings, errs
	}

	objects := parseFluxObjects(gotkSamples)
	snap, gitopsReady, gitopsErrs := w.loadGitOpsSnapshot(ctx)
	errs = append(errs, gitopsErrs...)
	if gitopsReady {
		enrichFluxSourceRefs(objects, snap)
	}

	// 2. Check Flux & kube-state-metrics observability coverage (blind spots).
	blindFindings, blindErrs := w.checkObservabilityCoverage(ctx, now, objects)
	findings = append(findings, blindFindings...)
	errs = append(errs, blindErrs...)

	// 3. Check Flux controller health (workqueue depth & reconcile errors).
	ctrlFindings, ctrlErrs := w.checkControllerHealth(ctx, now, objects)
	findings = append(findings, ctrlFindings...)
	errs = append(errs, ctrlErrs...)

	// 4. Enrich non-ready Flux objects with Loki flux-system logs.
	lokiErrorsByCluster := map[string][]clients.LogEntry{}
	if w.arsenal.Loki != nil {
		clustersWithIssues := map[string]bool{}
		for _, obj := range objects {
			if obj.Ready != "True" {
				clustersWithIssues[obj.Cluster] = true
			}
		}
		for cl := range clustersWithIssues {
			if !w.clusterAllowed(cl) {
				continue
			}
			logql := fmt.Sprintf(`{cluster=%q, namespace="flux-system", level="error"}`, cl)
			entries, lErr := w.arsenal.Loki.QueryLogs(ctx, logql, now.Add(-1*time.Hour), now, 200)
			if lErr != nil {
				errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "loki_flux_errors_" + cl, Error: lErr.Error()})
				continue
			}
			lokiErrorsByCluster[cl] = entries
		}
	}

	// 5. Evaluate readiness, suspended state, and HelmChart <-> HelmRelease revision drift.
	stateFindings := w.evaluateFluxStates(objects, lokiErrorsByCluster, now)
	findings = append(findings, stateFindings...)

	// 6. Check upstream Helm repositories & OCI registries for newer chart versions.
	upMode := w.cfg.Helm.EffectiveUpstreamMode()
	if (upMode == config.ModeRealtime || upMode == config.ModeDigest) && w.arsenal.Helm != nil {
		upFindings, upErrs := w.checkUpstreamFreshness(ctx, objects, snap, now)
		if upMode == config.ModeDigest {
			for i := range upFindings {
				upFindings[i].DigestOnly = true
			}
		}
		findings = append(findings, upFindings...)
		errs = append(errs, upErrs...)
	}

	// 7. Cross-cluster chart version & image tag parity (e.g. dev vs production).
	driftMode := w.cfg.Helm.EffectiveDriftMode()
	if w.cfg.Helm.CompareClusters && driftMode != config.ModeOff {
		driftFindings := w.checkCrossClusterDrift(objects, now)
		if driftMode == config.ModeDigest {
			for i := range driftFindings {
				driftFindings[i].DigestOnly = true
			}
		}
		findings = append(findings, driftFindings...)
	}

	// 8. Optional GitOps repo vs live cluster drift.
	if gitopsReady && driftMode != config.ModeOff {
		gitFindings, gitErrs := w.checkGitOpsDrift(objects, snap, now)
		if driftMode == config.ModeDigest {
			for i := range gitFindings {
				gitFindings[i].DigestOnly = true
			}
		}
		findings = append(findings, gitFindings...)
		errs = append(errs, gitErrs...)
	}

	for i := range findings {
		if mode == config.ModeDigest {
			findings[i].DigestOnly = true
		}
		findings[i].EnsureIDs()
	}
	return findings, errs
}

// RunUpstreamDigest runs only upstream Helm/OCI freshness checks (for weekly digest).
func (w *HelmWatcher) RunUpstreamDigest(ctx context.Context, now time.Time) ([]model.Finding, []model.WatcherError) {
	if !w.cfg.Helm.Enabled || !w.cfg.Helm.CheckUpstream || w.arsenal.Helm == nil || w.arsenal.Prometheus == nil {
		return nil, nil
	}
	gotkSamples, err := w.arsenal.Prometheus.QueryInstant(ctx, "gotk_resource_info", now)
	if err != nil {
		return nil, []model.WatcherError{{Watcher: w.Name(), Stage: "query_gotk_resource_info", Error: err.Error()}}
	}
	objects := parseFluxObjects(gotkSamples)
	snap, _, gitopsErrs := w.loadGitOpsSnapshot(ctx)
	findings, upErrs := w.checkUpstreamFreshness(ctx, objects, snap, now)
	for i := range findings {
		findings[i].EnsureIDs()
	}
	return findings, append(gitopsErrs, upErrs...)
}

// loadGitOpsSnapshot updates the managed checkout, then scans it. An update
// or scan failure is reported as a watcher error and disables drift claims for
// this run: a stale or partially updated tree must not be presented as drift.
func (w *HelmWatcher) loadGitOpsSnapshot(ctx context.Context) (clients.GitOpsSnapshot, bool, []model.WatcherError) {
	gitopsLoadMu.Lock()
	defer gitopsLoadMu.Unlock()

	path := w.cfg.Helm.GitOpsRepoPath
	if w.cfg.Helm.GitOpsRepoURL != "" {
		if err := clients.SyncGitOpsRepo(ctx, w.cfg.Helm.GitOpsRepoURL, w.cfg.Helm.GitOpsRepoDir, w.cfg.Helm.GitOpsRepoRef, 60*time.Second); err != nil {
			return clients.GitOpsSnapshot{}, false, []model.WatcherError{{Watcher: w.Name(), Stage: "sync_gitops_repo", Error: err.Error()}}
		}
		path = w.cfg.Helm.GitOpsRepoDir
		log.Printf("gitops: synced %s (%s)", path, w.cfg.Helm.GitOpsRepoRef)
	}
	if path == "" {
		return clients.GitOpsSnapshot{}, false, nil
	}
	snap, err := clients.ScanGitOpsRepo(path, w.cfg.Helm.GitOpsClusters)
	if err != nil {
		return clients.GitOpsSnapshot{}, false, []model.WatcherError{{Watcher: w.Name(), Stage: "scan_gitops_repo", Error: err.Error()}}
	}
	return snap, true, nil
}

func (w *HelmWatcher) clusterAllowed(cl string) bool {
	if len(w.cfg.Agent.Clusters) == 0 {
		return true
	}
	for _, allowed := range w.cfg.Agent.Clusters {
		if allowed == cl {
			return true
		}
	}
	return false
}

func parseFluxObjects(samples []clients.VectorSample) []fluxObject {
	out := make([]fluxObject, 0, len(samples))
	for _, s := range samples {
		m := s.Metric
		obj := fluxObject{
			Cluster:              m["cluster"],
			Kind:                 m["customresource_kind"],
			Namespace:            m["exported_namespace"],
			Name:                 m["name"],
			Ready:                m["ready"],
			Suspended:            strings.EqualFold(m["suspended"], "true"),
			Revision:             m["revision"],
			ChartName:            m["chart_name"],
			ChartVersion:         m["chart_version"],
			ChartSourceName:      m["chart_source_name"],
			ChartSourceNamespace: m["chart_source_namespace"],
			ImageTag:             m["image_tag"],
			URL:                  m["url"],
		}
		if obj.Namespace == "" {
			obj.Namespace = m["namespace"]
		}
		out = append(out, obj)
	}
	return out
}

func (w *HelmWatcher) checkObservabilityCoverage(ctx context.Context, now time.Time, objects []fluxObject) ([]model.Finding, []model.WatcherError) {
	var findings []model.Finding
	var errs []model.WatcherError

	hasGotk := map[string]bool{}
	for _, obj := range objects {
		hasGotk[obj.Cluster] = true
	}

	upSamples, err := w.arsenal.Prometheus.QueryInstant(ctx, `up{job=~"flux|kube-state-metrics"}`, now)
	if err != nil {
		errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "query_flux_up", Error: err.Error()})
		return findings, errs
	}

	ksmSeen := map[string]bool{}
	fluxSeen := map[string]bool{}
	for _, s := range upSamples {
		cl := s.Metric["cluster"]
		if !w.clusterAllowed(cl) {
			continue
		}
		job := s.Metric["job"]
		if job == "kube-state-metrics" {
			ksmSeen[cl] = true
		}
		if job == "flux" {
			fluxSeen[cl] = true
		}
		if s.Value < 1 {
			findings = append(findings, model.Finding{
				Watcher:     w.Name(),
				Category:    model.CategoryObservability,
				Severity:    model.SeverityCritical,
				Cluster:     cl,
				Service:     job,
				Resource:    s.Metric["instance"],
				Title:       fmt.Sprintf("%s scrape target down (%s)", job, cl),
				Summary:     fmt.Sprintf("Target job=%s instance=%s in cluster %s reports up=0", job, s.Metric["instance"], cl),
				Remediation: fmt.Sprintf("Check Alloy and pod health for %s in cluster %s", job, cl),
				DetectedAt:  now,
				Evidence: []model.Evidence{{
					Signal:       "prometheus",
					Metric:       "up",
					Query:        fmt.Sprintf(`up{cluster=%q,job=%q}`, cl, job),
					CurrentValue: new(s.Value),
					URL:          w.arsenal.Prometheus.ExploreURL(fmt.Sprintf(`up{cluster=%q,job=%q}`, cl, job), time.Hour),
				}},
			})
		}
	}

	for _, cl := range w.cfg.Agent.Clusters {
		if cl == "monitoring" {
			continue
		}
		if fluxSeen[cl] && !hasGotk[cl] {
			sev := model.SeverityWarning
			if cl == "production" {
				sev = model.SeverityCritical
			}
			summary := fmt.Sprintf("Cluster %s has active Flux controllers (job=flux) but 0 gotk_resource_info series", cl)
			if !ksmSeen[cl] {
				summary += " because kube-state-metrics is not reporting"
			}
			findings = append(findings, model.Finding{
				Watcher:      w.Name(),
				Category:     model.CategoryObservability,
				Severity:     sev,
				Cluster:      cl,
				Namespace:    "monitoring",
				Service:      "kube-state-metrics",
				Resource:     "gotk_resource_info",
				Title:        fmt.Sprintf("Flux/Helm monitoring blind spot in %s", cl),
				Summary:      summary,
				Remediation:  "Verify kube-state-metrics is deployed with customResourceState enabled and scraped by Alloy",
				RootCauseKey: fmt.Sprintf("ksm-blind:%s", cl),
				DetectedAt:   now,
				Evidence: []model.Evidence{{
					Signal: "prometheus",
					Query:  fmt.Sprintf(`gotk_resource_info{cluster=%q}`, cl),
					URL:    w.arsenal.Prometheus.ExploreURL(fmt.Sprintf(`gotk_resource_info{cluster=%q}`, cl), time.Hour),
				}},
			})
		}
	}
	return findings, errs
}

func (w *HelmWatcher) checkControllerHealth(ctx context.Context, now time.Time, objects []fluxObject) ([]model.Finding, []model.WatcherError) {
	var findings []model.Finding
	var errs []model.WatcherError

	failedRepoByCluster := map[string][]fluxObject{}
	for _, obj := range objects {
		if w.clusterAllowed(obj.Cluster) && obj.Kind == "HelmRepository" && obj.Ready == "False" && !obj.Suspended {
			failedRepoByCluster[obj.Cluster] = append(failedRepoByCluster[obj.Cluster], obj)
		}
	}

	qSamples, err := w.arsenal.Prometheus.QueryInstant(ctx, `max by (cluster, name) (workqueue_depth{job="flux"}) > 5`, now)
	if err != nil {
		errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "query_flux_workqueue", Error: err.Error()})
	} else {
		for _, s := range qSamples {
			cl := s.Metric["cluster"]
			if !w.clusterAllowed(cl) {
				continue
			}
			var affectedBy string
			qName := s.Metric["name"]
			if (qName == "helmchart" || qName == "helmrepository" || qName == "helmrelease") && len(failedRepoByCluster[cl]) == 1 {
				affectedBy = fluxSourceRootKey(failedRepoByCluster[cl][0])
			}
			findings = append(findings, model.Finding{
				Watcher:       w.Name(),
				Category:      model.CategoryHelm,
				Severity:      model.SeverityWarning,
				Cluster:       cl,
				Namespace:     "flux-system",
				Service:       qName,
				Resource:      "workqueue/" + qName,
				Title:         fmt.Sprintf("Flux controller workqueue backlog (%s)", qName),
				Summary:       fmt.Sprintf("Cluster %s queue %s has %.0f pending items", cl, qName, s.Value),
				Remediation:   "Inspect helm-controller/source-controller CPU, registry timeouts, and slow Helm upgrades",
				AffectedByKey: affectedBy,
				DetectedAt:    now,
				Evidence: []model.Evidence{{
					Signal:       "prometheus",
					Metric:       "workqueue_depth",
					CurrentValue: new(s.Value),
					URL:          w.arsenal.Prometheus.ExploreURL(fmt.Sprintf(`workqueue_depth{cluster=%q,job="flux"}`, cl), time.Hour),
				}},
			})
		}
	}
	return findings, errs
}

func (w *HelmWatcher) evaluateFluxStates(objects []fluxObject, lokiErrors map[string][]clients.LogEntry, now time.Time) []model.Finding {
	var findings []model.Finding

	// Keep namespace-qualified identities and correlate only an unambiguous source.
	helmChartsByChart := map[string][]fluxObject{}
	chartSourceByRel := map[string][]fluxObject{}
	var sources []fluxObject
	for _, obj := range objects {
		if !w.clusterAllowed(obj.Cluster) {
			continue
		}
		if obj.Kind == "HelmChart" && obj.ChartName != "" {
			key := fmt.Sprintf("%s|%s", obj.Cluster, obj.Name)
			helmChartsByChart[key] = append(helmChartsByChart[key], obj)
		}
		if obj.Kind == "HelmRelease" && obj.ChartName != "" && obj.ChartSourceName != "" {
			key := fmt.Sprintf("%s|%s|%s", obj.Cluster, obj.Namespace, obj.ChartName)
			chartSourceByRel[key] = append(chartSourceByRel[key], obj)
		}
		if obj.Kind == "HelmRepository" || obj.Kind == "GitRepository" || obj.Kind == "OCIRepository" {
			sources = append(sources, obj)
		}
	}
	seenReady := map[string]bool{}
	for _, obj := range objects {
		if !w.clusterAllowed(obj.Cluster) {
			continue
		}
		resID := fmt.Sprintf("%s %s/%s", obj.Kind, obj.Namespace, obj.Name)
		trackKey := obj.Cluster + "|" + resID
		seenReady[trackKey] = true
		w.noteFluxReady(trackKey, obj.Ready != "False" || obj.Suspended, now)
		if obj.Suspended {
			findings = append(findings, model.Finding{
				Watcher:     w.Name(),
				Category:    model.CategoryHelm,
				Severity:    model.SeverityWarning,
				Cluster:     obj.Cluster,
				Namespace:   obj.Namespace,
				Service:     obj.Name,
				Resource:    resID,
				Title:       fmt.Sprintf("Flux resource suspended: %s", resID),
				Summary:     fmt.Sprintf("%s in cluster %s has spec.suspend=true (GitOps updates paused)", resID, obj.Cluster),
				Remediation: fmt.Sprintf("Run `flux resume %s %s -n %s` if pause was temporary", strings.ToLower(obj.Kind), obj.Name, obj.Namespace),
				DetectedAt:  now,
			})
			continue
		}

		if obj.Ready == "False" || obj.Ready == "Unknown" {
			logSamples := matchFluxLogSamples(lokiErrors[obj.Cluster], obj.Name)
			sev := model.SeverityWarning
			var holdFor time.Duration
			summaryNote := ""
			if obj.Ready == "Unknown" {
				holdFor = w.cfg.Helm.UnknownFor.Duration
			} else {
				// ready=False is only paged immediately on explicit failure text.
				// A rollout in progress ("timeout waiting for ... InProgress") or
				// missing logs hold as a warning; a stuck object escalates.
				switch classifyFluxLogSamples(logSamples) {
				case fluxClassFailed:
					sev = model.SeverityCritical
				case fluxClassTransient:
					holdFor = w.cfg.Helm.NotReadyFor.Duration
					summaryNote = " (rollout/reconcile in progress)"
				default:
					holdFor = w.cfg.Helm.NotReadyFor.Duration
					summaryNote = " (no failure logs, holding before paging)"
				}
				if sev != model.SeverityCritical && w.cfg.Helm.EscalateAfter.Duration > 0 {
					if stuck := w.fluxFalseFor(trackKey, now); stuck >= w.cfg.Helm.EscalateAfter.Duration {
						sev = model.SeverityCritical
						holdFor = 0
						summaryNote = fmt.Sprintf(" (not ready for %s, escalating)", stuck.Round(time.Minute))
					}
				}
			}
			var rootKey, affectedBy string
			if obj.Kind == "HelmRepository" || obj.Kind == "GitRepository" || obj.Kind == "OCIRepository" {
				rootKey = fluxSourceRootKey(obj)
			} else {
				ref := obj
				if ref.ChartSourceName == "" && obj.Kind == "HelmChart" {
					rels := chartSourceByRel[fmt.Sprintf("%s|%s|%s", obj.Cluster, obj.Namespace, obj.ChartName)]
					if len(rels) == 1 {
						ref.ChartSourceName = rels[0].ChartSourceName
						ref.ChartSourceNamespace = rels[0].ChartSourceNamespace
					}
				}
				source, found := resolveFluxSource(ref, sources, logSamples)
				if found && source.Ready == "False" && !source.Suspended {
					affectedBy = fluxSourceRootKey(source)
				}
			}
			// A Kustomization whose health check only waits on failing Flux
			// sources is a symptom of the source, not an independent incident.
			if obj.Kind == "Kustomization" && affectedBy == "" {
				for _, entry := range parseFluxWaitEntries(logSamples) {
					src, found := findFluxSource(sources, obj.Cluster, entry.kind, entry.namespace, entry.name)
					if found && src.Ready == "False" && !src.Suspended {
						affectedBy = fluxSourceRootKey(src)
						break
					}
				}
			}
			sev, holdFor = w.applyFluxSeverityOverride(obj, sev, holdFor)
			summary := fmt.Sprintf("%s in cluster %s is ready=%q%s", resID, obj.Cluster, obj.Ready, summaryNote)
			if obj.Revision != "" {
				summary += fmt.Sprintf(" (lastApplied=%s)", obj.Revision)
			} else if obj.Kind == "HelmRelease" {
				summary += " (no applied revision)"
			}
			if len(logSamples) > 0 {
				summary += ": " + logSamples[0]
			}

			evs := []model.Evidence{{
				Signal: "prometheus",
				Metric: "gotk_resource_info",
				Query:  fmt.Sprintf(`gotk_resource_info{cluster=%q,customresource_kind=%q,name=%q}`, obj.Cluster, obj.Kind, obj.Name),
				URL:    w.arsenal.Prometheus.ExploreURL(fmt.Sprintf(`gotk_resource_info{cluster=%q,ready!="True"}`, obj.Cluster), time.Hour),
				Details: map[string]string{
					"ready":            obj.Ready,
					"revision":         obj.Revision,
					"chart":            obj.ChartName,
					"source":           obj.ChartSourceName,
					"source_namespace": obj.ChartSourceNamespace,
					"url":              obj.URL,
				},
			}}
			if len(logSamples) > 0 && w.arsenal.Loki != nil {
				evs = append(evs, model.Evidence{
					Signal:  "loki",
					Query:   fmt.Sprintf(`{cluster=%q,namespace="flux-system"} |= %q`, obj.Cluster, obj.Name),
					Samples: logSamples,
					URL:     w.arsenal.Loki.ExploreURL(fmt.Sprintf(`{cluster=%q,namespace="flux-system"} |= %q`, obj.Cluster, obj.Name), time.Hour),
				})
			}

			findings = append(findings, model.Finding{
				HoldFor: holdFor,
				Labels: map[string]string{
					"flux_kind":             obj.Kind,
					"flux_ready":            obj.Ready,
					"flux_source":           obj.ChartSourceName,
					"flux_source_namespace": obj.ChartSourceNamespace,
				},
				Watcher:       w.Name(),
				Category:      model.CategoryHelm,
				Severity:      sev,
				Cluster:       obj.Cluster,
				Namespace:     obj.Namespace,
				Service:       obj.Name,
				Resource:      resID,
				Title:         fmt.Sprintf("Flux %s not ready (%s)", obj.Kind, obj.Name),
				Summary:       summary,
				Remediation:   fmt.Sprintf("Inspect `flux get %s %s -n %s` and source-controller/helm-controller logs", strings.ToLower(obj.Kind), obj.Name, obj.Namespace),
				RootCauseKey:  rootKey,
				AffectedByKey: affectedBy,
				DetectedAt:    now,
				Evidence:      evs,
			})
		}

		// Check HelmChart vs HelmRelease revision sync.
		if obj.Kind == "HelmRelease" && obj.Revision != "" {
			chartKey := fmt.Sprintf("%s|%s-%s", obj.Cluster, obj.Namespace, obj.Name)
			charts := helmChartsByChart[chartKey]
			if len(charts) == 1 && charts[0].Revision != "" && charts[0].Revision != obj.Revision {
				hc := charts[0]
				findings = append(findings, model.Finding{
					Watcher:     w.Name(),
					Category:    model.CategoryHelm,
					Severity:    model.SeverityWarning,
					Cluster:     obj.Cluster,
					Namespace:   obj.Namespace,
					Service:     obj.Name,
					Resource:    resID,
					Title:       fmt.Sprintf("HelmRelease vs HelmChart revision mismatch (%s)", obj.Name),
					Summary:     fmt.Sprintf("HelmRelease %s/%s applied %s, while HelmChart %s is at %s", obj.Namespace, obj.Name, obj.Revision, hc.Name, hc.Revision),
					Remediation: fmt.Sprintf("Check `flux get helmrelease %s -n %s` for stalled or failed upgrade", obj.Name, obj.Namespace),
					DetectedAt:  now,
				})
			}
		}
	}

	w.pruneFalseSince(seenReady)
	return findings
}

// fluxFailureClass separates a confirmed failure from a rollout in progress.
type fluxFailureClass int

const (
	fluxClassUnknown   fluxFailureClass = iota // no logs or unrecognized text
	fluxClassTransient                         // rollout/reconcile in progress
	fluxClassFailed                            // explicit failure text
)

// Lowercase substrings that prove a real failure; checked before the
// transient markers because health-check timeouts name the dependent status.
var fluxFailureIndicators = []string{
	"status: 'false'",
	"unauthorized",
	"forbidden",
	"connection refused",
	"no such host",
	"failed to fetch",
	"failed to download",
	"failed to login",
	"verification failed",
	"reconciliation failed",
	"upgrade failed",
	"install failed",
	"not found",
	"certificate",
	"timeout exceeded",
	"i/o timeout",
	"tls handshake",
}

func classifyFluxLogSamples(samples []string) fluxFailureClass {
	transient := false
	for _, s := range samples {
		low := strings.ToLower(s)
		for _, ind := range fluxFailureIndicators {
			if strings.Contains(low, ind) {
				return fluxClassFailed
			}
		}
		if strings.Contains(low, "inprogress") || strings.Contains(low, "reconciliation in progress") {
			transient = true
		}
	}
	if transient {
		return fluxClassTransient
	}
	return fluxClassUnknown
}

var fluxWaitEntryRe = regexp.MustCompile(`(?i)(HelmRepository|GitRepository|OCIRepository|HelmRelease|Kustomization|HelmChart)/([a-z0-9][a-z0-9-]*)/([a-z0-9][a-z0-9.-]*)\s+status:\s*'(\w+)'`)

type fluxWaitEntry struct {
	kind      string
	namespace string
	name      string
	status    string
}

// parseFluxWaitEntries extracts "Kind/namespace/name status: 'X'" items from
// Flux health-check messages like "timeout waiting for: [...]".
func parseFluxWaitEntries(samples []string) []fluxWaitEntry {
	var out []fluxWaitEntry
	seen := map[string]bool{}
	for _, s := range samples {
		for _, m := range fluxWaitEntryRe.FindAllStringSubmatch(s, -1) {
			key := m[1] + "/" + m[2] + "/" + m[3]
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, fluxWaitEntry{kind: m[1], namespace: m[2], name: m[3], status: m[4]})
		}
	}
	return out
}

func findFluxSource(sources []fluxObject, cluster, kind, namespace, name string) (fluxObject, bool) {
	for _, s := range sources {
		if s.Cluster == cluster && s.Kind == kind && s.Namespace == namespace && s.Name == name {
			return s, true
		}
	}
	return fluxObject{}, false
}

func (w *HelmWatcher) noteFluxReady(key string, ready bool, now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ready {
		delete(w.falseSince, key)
		return
	}
	if _, ok := w.falseSince[key]; !ok {
		w.falseSince[key] = now
	}
}

func (w *HelmWatcher) fluxFalseFor(key string, now time.Time) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	since, ok := w.falseSince[key]
	if !ok {
		return 0
	}
	return now.Sub(since)
}

func (w *HelmWatcher) pruneFalseSince(seen map[string]bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for k := range w.falseSince {
		if !seen[k] {
			delete(w.falseSince, k)
		}
	}
}

// applyFluxSeverityOverride reclassifies a not-ready finding for a configured
// cluster/namespace/kind scope; the first matching override wins.
func (w *HelmWatcher) applyFluxSeverityOverride(obj fluxObject, sev model.Severity, holdFor time.Duration) (model.Severity, time.Duration) {
	for _, ov := range w.cfg.Helm.SeverityOverrides {
		if ov.Cluster != "" && ov.Cluster != obj.Cluster {
			continue
		}
		if !fluxNamespaceMatches(ov.Namespaces, obj.Namespace) {
			continue
		}
		if len(ov.Kinds) > 0 && !fluxKindListed(ov.Kinds, obj.Kind) {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(ov.Severity)) {
		case "critical":
			sev = model.SeverityCritical
		case "warning":
			sev = model.SeverityWarning
		case "info":
			sev = model.SeverityInfo
		}
		if ov.HoldFor.Duration > 0 {
			holdFor = ov.HoldFor.Duration
		}
		return sev, holdFor
	}
	return sev, holdFor
}

// fluxNamespaceMatches: positive entries require membership, "!name" entries
// exclude; with only negations every other namespace matches.
func fluxNamespaceMatches(patterns []string, namespace string) bool {
	if len(patterns) == 0 {
		return true
	}
	hasPositive, matched := false, false
	for _, p := range patterns {
		if name, negated := strings.CutPrefix(p, "!"); negated {
			if name == namespace {
				return false
			}
			continue
		}
		hasPositive = true
		if p == namespace {
			matched = true
		}
	}
	return !hasPositive || matched
}

func fluxKindListed(kinds []string, kind string) bool {
	for _, k := range kinds {
		if strings.EqualFold(k, kind) {
			return true
		}
	}
	return false
}

func matchFluxLogSamples(entries []clients.LogEntry, objectName string) []string {
	if len(entries) == 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, e := range entries {
		if !strings.Contains(e.Line, objectName) {
			continue
		}
		formatted := extractFluxErrorText(e.Line)
		if formatted == "" || seen[formatted] {
			continue
		}
		seen[formatted] = true
		out = append(out, formatted)
		if len(out) >= 3 {
			break
		}
	}
	return out
}

func extractFluxErrorText(line string) string {
	var parsed map[string]any
	if err := json.Unmarshal([]byte(line), &parsed); err == nil {
		if errText, ok := parsed["error"].(string); ok && errText != "" {
			return errText
		}
		if msg, ok := parsed["msg"].(string); ok && msg != "" {
			return msg
		}
	}
	trimmed := strings.TrimSpace(line)
	if len(trimmed) > 220 {
		return trimmed[:220] + "…"
	}
	return trimmed
}

type repoKey struct {
	Cluster   string
	Namespace string
	Name      string
}

type repoMeta struct {
	Name      string
	Namespace string
	Type      string
	URL       string
	Username  string
	Password  string
}

func resolveHelmRepo(obj fluxObject, repos map[repoKey]repoMeta, overrides map[string]repoMeta) (repoMeta, error) {
	if repo, ok := overrides[obj.ChartSourceName]; ok {
		repo.Namespace = obj.ChartSourceNamespace
		return repo, nil
	}
	if obj.ChartSourceNamespace != "" {
		return repos[repoKey{obj.Cluster, obj.ChartSourceNamespace, obj.ChartSourceName}], nil
	}
	var match repoMeta
	matches := 0
	for key, repo := range repos {
		if key.Cluster == obj.Cluster && key.Name == obj.ChartSourceName {
			match = repo
			matches++
		}
	}
	if matches > 1 {
		return repoMeta{}, fmt.Errorf("HelmRelease %s/%s/%s: source %q is ambiguous without chart source namespace", obj.Cluster, obj.Namespace, obj.Name, obj.ChartSourceName)
	}
	return match, nil
}

func fluxSourceRootKey(source fluxObject) string {
	return fmt.Sprintf("flux-source:%s:%s:%s", source.Cluster, source.Namespace, source.Name)
}

func resolveFluxSource(ref fluxObject, sources []fluxObject, logSamples []string) (fluxObject, bool) {
	var match fluxObject
	matches := 0
	for _, source := range sources {
		if source.Cluster != ref.Cluster {
			continue
		}
		if ref.ChartSourceName != "" {
			if source.Name != ref.ChartSourceName || (ref.ChartSourceNamespace != "" && source.Namespace != ref.ChartSourceNamespace) {
				continue
			}
		} else {
			// Without a sourceRef, a HelmChart's own namespace can narrow
			// candidates. Other resources need supporting log evidence.
			sameNamespace := ref.Kind == "HelmChart" && source.Namespace == ref.Namespace
			host := strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(source.URL, "oci://"), "https://"), "http://")
			host = strings.SplitN(host, "/", 2)[0]
			logMatch := false
			for _, sample := range logSamples {
				if host != "" && strings.Contains(sample, host) {
					logMatch = true
					break
				}
			}
			if !sameNamespace && !logMatch {
				continue
			}
		}
		match = source
		matches++
	}
	return match, matches == 1
}

func enrichFluxSourceRefs(objects []fluxObject, snap clients.GitOpsSnapshot) {
	byRelease := map[repoKey][]clients.GitOpsHelmRelease{}
	for _, rel := range snap.Releases {
		key := repoKey{rel.Cluster, rel.Namespace, rel.Name}
		byRelease[key] = append(byRelease[key], rel)
	}
	for i := range objects {
		obj := &objects[i]
		if obj.Kind != "HelmRelease" {
			continue
		}
		rels := byRelease[repoKey{obj.Cluster, obj.Namespace, obj.Name}]
		if len(rels) != 1 {
			continue
		}
		rel := rels[0]
		if obj.ChartSourceName != "" && obj.ChartSourceName != rel.SourceName {
			continue
		}
		if obj.ChartSourceName == "" {
			obj.ChartSourceName = rel.SourceName
		}
		if obj.ChartSourceNamespace == "" {
			obj.ChartSourceNamespace = rel.SourceNamespace
		}
	}
}

type chartReleaseRef struct {
	Cluster   string
	Namespace string
	Name      string
	Version   string
	Source    string
	Chart     string
}

func (w *HelmWatcher) checkUpstreamFreshness(ctx context.Context, objects []fluxObject, snap clients.GitOpsSnapshot, now time.Time) ([]model.Finding, []model.WatcherError) {
	var findings []model.Finding
	var errs []model.WatcherError

	repos := map[repoKey]repoMeta{}
	// Discover only in selected clusters; explicit name-based config is separate.
	for _, obj := range objects {
		if w.clusterAllowed(obj.Cluster) && obj.Kind == "HelmRepository" && obj.URL != "" {
			rType := "helm"
			if strings.HasPrefix(obj.URL, "oci://") {
				rType = "oci"
			}
			repos[repoKey{obj.Cluster, obj.Namespace, obj.Name}] = repoMeta{Name: obj.Name, Namespace: obj.Namespace, Type: rType, URL: obj.URL}
		}
	}
	for _, r := range snap.Repositories {
		if !w.clusterAllowed(r.Cluster) {
			continue
		}
		key := repoKey{r.Cluster, r.Namespace, r.Name}
		if _, exists := repos[key]; !exists {
			repos[key] = repoMeta{Name: r.Name, Namespace: r.Namespace, Type: r.Type, URL: r.URL}
		}
	}
	overrides := map[string]repoMeta{}
	// Explicit config overrides/adds auth credentials and repos.
	for _, r := range w.cfg.Helm.Repositories {
		rType := r.Type
		if rType == "" {
			if strings.HasPrefix(r.URL, "oci://") {
				rType = "oci"
			} else {
				rType = "helm"
			}
		}
		overrides[r.Name] = repoMeta{
			Name:     r.Name,
			Type:     rType,
			URL:      r.URL,
			Username: r.Username,
			Password: r.Password,
		}
	}

	// Group deployed HelmReleases by (cluster, source, chart, deployedVersion) so shared
	// charts (e.g. many services on app-charts/service:1.6.2) don't spam redundant requests/findings.
	type groupKey struct {
		Cluster         string
		Source          string
		SourceNamespace string
		Chart           string
		Version         string
	}
	groups := map[groupKey][]chartReleaseRef{}
	groupRepos := map[groupKey]repoMeta{}
	for _, obj := range objects {
		if !w.clusterAllowed(obj.Cluster) || obj.Kind != "HelmRelease" || obj.ChartName == "" || obj.Revision == "" {
			continue
		}
		repo, resolveErr := resolveHelmRepo(obj, repos, overrides)
		if resolveErr != nil {
			errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "resolve_helm_source", Error: resolveErr.Error()})
			continue
		}
		if repo.URL == "" {
			continue
		}
		k := groupKey{
			Cluster:         obj.Cluster,
			Source:          obj.ChartSourceName,
			SourceNamespace: repo.Namespace,
			Chart:           obj.ChartName,
			Version:         obj.Revision,
		}
		groupRepos[k] = repo
		groups[k] = append(groups[k], chartReleaseRef{
			Cluster:   obj.Cluster,
			Namespace: obj.Namespace,
			Name:      obj.Name,
			Version:   obj.Revision,
			Source:    obj.ChartSourceName,
			Chart:     obj.ChartName,
		})
	}

	helmCatalogCache := map[string]clients.HelmRepoCatalog{}
	helmCatalogErr := map[string]error{}
	ociLatestCache := map[string]semver.Version{}
	ociFoundCache := map[string]bool{}
	ociErrCache := map[string]error{}

	keys := make([]groupKey, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		return fmt.Sprintf("%s/%s/%s/%s/%s", keys[i].Cluster, keys[i].SourceNamespace, keys[i].Source, keys[i].Chart, keys[i].Version) <
			fmt.Sprintf("%s/%s/%s/%s/%s", keys[j].Cluster, keys[j].SourceNamespace, keys[j].Source, keys[j].Chart, keys[j].Version)
	})

	for _, k := range keys {
		rels := groups[k]
		repo := groupRepos[k]

		curVer, err := semver.Parse(k.Version)
		if err != nil {
			continue
		}

		var latestVer semver.Version
		var hasLatest bool
		var deprecated bool

		if repo.Type == "oci" {
			cacheKey := repo.URL + "|" + k.Chart
			if cachedErr, seenErr := ociErrCache[cacheKey]; seenErr {
				if cachedErr != nil {
					continue
				}
				latestVer = ociLatestCache[cacheKey]
				hasLatest = ociFoundCache[cacheKey]
			} else {
				tags, tagErr := w.arsenal.Helm.ListOCITags(ctx, repo.URL, k.Chart, repo.Username, repo.Password)
				if tagErr != nil {
					ociErrCache[cacheKey] = tagErr
					if errors.Is(tagErr, clients.ErrOCIUnauthorized) {
						findings = append(findings, model.Finding{
							Watcher:     w.Name(),
							Category:    model.CategoryHelm,
							Severity:    model.SeverityInfo,
							Cluster:     k.Cluster,
							Namespace:   repo.Namespace,
							Service:     repo.Name,
							Resource:    "HelmRepository " + repo.Namespace + "/" + repo.Name,
							Title:       fmt.Sprintf("OCI chart registry requires credentials (%s)", repo.Name),
							Summary:     fmt.Sprintf("Skipped upstream OCI tag freshness check for %s (%s): authentication required", repo.Name, repo.URL),
							Remediation: "Set OCI_REGISTRY_USER and OCI_REGISTRY_PASSWORD if upstream OCI chart version checks are desired",
							DetectedAt:  now,
						})
						continue
					}
					errs = append(errs, model.WatcherError{
						Watcher: w.Name(),
						Stage:   fmt.Sprintf("oci_tags_%s_%s", repo.Name, k.Chart),
						Error:   tagErr.Error(),
					})
					continue
				}
				ociErrCache[cacheKey] = nil
				latestVer, hasLatest = semver.LatestStable(tags)
				ociLatestCache[cacheKey] = latestVer
				ociFoundCache[cacheKey] = hasLatest
			}
		} else {
			cat, cached := helmCatalogCache[repo.URL]
			if !cached {
				if prevErr, seenErr := helmCatalogErr[repo.URL]; seenErr {
					if prevErr != nil {
						continue
					}
				} else {
					var fetchErr error
					cat, fetchErr = w.arsenal.Helm.FetchHelmRepoCatalog(ctx, repo.URL)
					helmCatalogErr[repo.URL] = fetchErr
					if fetchErr != nil {
						errs = append(errs, model.WatcherError{
							Watcher: w.Name(),
							Stage:   "helm_index_" + repo.Name,
							Error:   fetchErr.Error(),
						})
						continue
					}
					helmCatalogCache[repo.URL] = cat
				}
			}
			deprecated = clients.IsChartVersionDeprecated(cat, k.Chart, k.Version)
			if info, found := clients.LatestChartVersion(cat, k.Chart); found {
				if parsed, pErr := semver.Parse(info.Version); pErr == nil {
					latestVer = parsed
					hasLatest = true
				}
			}
		}

		relNames := make([]string, 0, len(rels))
		for _, r := range rels {
			relNames = append(relNames, r.Namespace+"/"+r.Name)
		}
		sort.Strings(relNames)

		if deprecated {
			findings = append(findings, model.Finding{
				Maintenance: true,
				Fingerprint: model.ComputeFingerprint("helm", "deprecated", k.Cluster, k.SourceNamespace, k.Source, k.Chart),
				Watcher:     w.Name(),
				Category:    model.CategoryHelm,
				Severity:    model.SeverityWarning,
				Cluster:     k.Cluster,
				Service:     k.Chart,
				Resource:    fmt.Sprintf("chart/%s/%s/%s@%s", k.SourceNamespace, k.Source, k.Chart, k.Version),
				Title:       fmt.Sprintf("Deprecated Helm chart version in use: %s@%s", k.Chart, k.Version),
				Summary:     fmt.Sprintf("Chart %s:%s from %s is marked deprecated (releases: %s)", k.Chart, k.Version, k.Source, summarizeNames(relNames, 5)),
				Remediation: "Plan upgrade to a supported chart version",
				DetectedAt:  now,
			})
		}

		if !hasLatest {
			continue
		}
		diffKind := semver.DiffKind(curVer, latestVer)
		if diffKind == "none" || diffKind == "ahead" {
			continue
		}

		// Check pinned chart policy.
		if pinned, isPinned := w.cfg.Helm.PinnedCharts[k.Chart]; isPinned {
			if pinned.Version == k.Version {
				findings = append(findings, model.Finding{
					Maintenance: true,
					Fingerprint: model.ComputeFingerprint("helm", "pinned", k.Cluster, k.SourceNamespace, k.Source, k.Chart),
					Watcher:     w.Name(),
					Category:    model.CategoryHelm,
					Severity:    model.SeverityInfo,
					Cluster:     k.Cluster,
					Service:     k.Chart,
					Resource:    fmt.Sprintf("chart/%s/%s/%s@%s", k.SourceNamespace, k.Source, k.Chart, k.Version),
					Title:       fmt.Sprintf("Helm chart pinned: %s@%s (upstream %s)", k.Chart, k.Version, latestVer.String()),
					Summary:     fmt.Sprintf("%s is pinned at %s (%s); upstream latest is %s", k.Chart, k.Version, pinned.Reason, latestVer.String()),
					DetectedAt:  now,
				})
				continue
			}
			findings = append(findings, model.Finding{
				Maintenance: true,
				Fingerprint: model.ComputeFingerprint("helm", "pin_mismatch", k.Cluster, k.SourceNamespace, k.Source, k.Chart),
				Watcher:     w.Name(),
				Category:    model.CategoryHelm,
				Severity:    model.SeverityWarning,
				Cluster:     k.Cluster,
				Service:     k.Chart,
				Resource:    fmt.Sprintf("chart/%s/%s/%s@%s", k.SourceNamespace, k.Source, k.Chart, k.Version),
				Title:       fmt.Sprintf("Pinned Helm chart version mismatch: %s@%s != %s", k.Chart, k.Version, pinned.Version),
				Summary:     fmt.Sprintf("%s is running %s in %s, expected pinned version %s (%s)", k.Chart, k.Version, k.Cluster, pinned.Version, pinned.Reason),
				Remediation: fmt.Sprintf("Restore chart version to %s or update pinned_charts policy", pinned.Version),
				DetectedAt:  now,
			})
			continue
		}

		sev := model.SeverityInfo
		if diffKind == "major" || diffKind == "minor" {
			sev = model.SeverityWarning
		}
		findings = append(findings, model.Finding{
			Maintenance: true,
			Fingerprint: model.ComputeFingerprint("helm", "outdated", k.Cluster, k.SourceNamespace, k.Source, k.Chart),
			Watcher:     w.Name(),
			Category:    model.CategoryHelm,
			Severity:    sev,
			Cluster:     k.Cluster,
			Service:     k.Chart,
			Resource:    fmt.Sprintf("chart/%s/%s/%s", k.SourceNamespace, k.Source, k.Chart),
			Title:       fmt.Sprintf("Outdated Helm chart (%s): %s %s -> %s", diffKind, k.Chart, k.Version, latestVer.String()),
			Summary:     fmt.Sprintf("%d release(s) in %s use %s/%s %s; latest stable is %s (%s)", len(rels), k.Cluster, k.Source, k.Chart, k.Version, latestVer.String(), summarizeNames(relNames, 5)),
			Remediation: fmt.Sprintf("Review changelog for %s %s -> %s and bump HelmRelease spec.chart.spec.version", k.Chart, k.Version, latestVer.String()),
			DetectedAt:  now,
			Evidence: []model.Evidence{{
				Signal:  "helm_repo",
				Samples: relNames,
				Details: map[string]string{
					"repository":       repo.URL,
					"source_namespace": k.SourceNamespace,
					"current":          k.Version,
					"latest":           latestVer.String(),
					"diff":             diffKind,
				},
			}},
		})
	}

	return findings, errs
}

func (w *HelmWatcher) checkCrossClusterDrift(objects []fluxObject, now time.Time) []model.Finding {
	type releaseKey struct {
		Namespace string
		Name      string
	}
	byRelease := map[releaseKey]map[string]fluxObject{}
	for _, obj := range objects {
		if !w.clusterAllowed(obj.Cluster) || obj.Kind != "HelmRelease" {
			continue
		}
		rk := releaseKey{Namespace: obj.Namespace, Name: obj.Name}
		if byRelease[rk] == nil {
			byRelease[rk] = map[string]fluxObject{}
		}
		byRelease[rk][obj.Cluster] = obj
	}

	var findings []model.Finding
	for rk, clMap := range byRelease {
		if len(clMap) < 2 {
			continue
		}
		versions := map[string]string{}
		for cl, obj := range clMap {
			if obj.Revision != "" {
				versions[cl] = obj.Revision
			}
		}
		if len(versions) >= 2 && !allEqualValues(versions) {
			findings = append(findings, model.Finding{
				Maintenance: true,
				Watcher:     w.Name(),
				Category:    model.CategoryHelm,
				Severity:    model.SeverityInfo,
				Namespace:   rk.Namespace,
				Service:     rk.Name,
				Resource:    fmt.Sprintf("HelmRelease %s/%s", rk.Namespace, rk.Name),
				Title:       fmt.Sprintf("Cross-cluster Helm chart version drift: %s/%s", rk.Namespace, rk.Name),
				Summary:     fmt.Sprintf("Chart versions differ across clusters: %s", formatClusterMap(versions)),
				Remediation: "Verify whether dev/production chart difference is intentional rollout or forgotten promotion",
				DetectedAt:  now,
			})
		}
	}
	return findings
}

func (w *HelmWatcher) checkGitOpsDrift(objects []fluxObject, snap clients.GitOpsSnapshot, now time.Time) ([]model.Finding, []model.WatcherError) {
	var findings []model.Finding
	var errs []model.WatcherError

	liveByKey := map[string]fluxObject{}
	liveClusterPresent := map[string]bool{}
	for _, obj := range objects {
		if w.clusterAllowed(obj.Cluster) && obj.Kind == "HelmRelease" {
			liveClusterPresent[obj.Cluster] = true
			liveByKey[fmt.Sprintf("%s|%s|%s", obj.Cluster, obj.Namespace, obj.Name)] = obj
		}
	}

	for _, gitRel := range snap.Releases {
		if !w.clusterAllowed(gitRel.Cluster) || !liveClusterPresent[gitRel.Cluster] {
			continue
		}
		key := fmt.Sprintf("%s|%s|%s", gitRel.Cluster, gitRel.Namespace, gitRel.Name)
		live, ok := liveByKey[key]
		if !ok {
			findings = append(findings, model.Finding{
				Watcher:     w.Name(),
				Category:    model.CategoryHelm,
				Severity:    model.SeverityWarning,
				Cluster:     gitRel.Cluster,
				Namespace:   gitRel.Namespace,
				Service:     gitRel.Name,
				Resource:    fmt.Sprintf("HelmRelease %s/%s", gitRel.Namespace, gitRel.Name),
				Title:       fmt.Sprintf("GitOps HelmRelease missing in cluster: %s/%s", gitRel.Namespace, gitRel.Name),
				Summary:     fmt.Sprintf("Declared in %s (%s@%s) but absent from live gotk_resource_info in %s", gitRel.FilePath, gitRel.Chart, gitRel.Version, gitRel.Cluster),
				Remediation: "Check Flux Kustomization status and git sync revision",
				DetectedAt:  now,
			})
			continue
		}
		versionDrift := false
		if gitRel.Version != "" && live.Revision != "" {
			matches, constraintErr := semver.Satisfies(live.Revision, gitRel.Version)
			if constraintErr != nil {
				errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "gitops_version_constraint", Error: fmt.Sprintf("%s/%s/%s: %v", gitRel.Cluster, gitRel.Namespace, gitRel.Name, constraintErr)})
			} else {
				versionDrift = !matches
			}
		}
		if versionDrift {
			findings = append(findings, model.Finding{
				Maintenance: true,
				Watcher:     w.Name(),
				Category:    model.CategoryHelm,
				Severity:    model.SeverityWarning,
				Cluster:     gitRel.Cluster,
				Namespace:   gitRel.Namespace,
				Service:     gitRel.Name,
				Resource:    fmt.Sprintf("HelmRelease %s/%s", gitRel.Namespace, gitRel.Name),
				Title:       fmt.Sprintf("GitOps vs cluster chart drift: %s/%s", gitRel.Namespace, gitRel.Name),
				Summary:     fmt.Sprintf("Git (%s) declares %s@%s, live cluster %s runs %s", gitRel.FilePath, gitRel.Chart, gitRel.Version, gitRel.Cluster, live.Revision),
				Remediation: "Inspect HelmRelease status and reconciliation events to distinguish rollout progress, failed upgrade, and intentional rollback",
				DetectedAt:  now,
			})
		}
		if gitRel.ImageTag != "" && live.ImageTag != "" && gitRel.ImageTag != live.ImageTag {
			findings = append(findings, model.Finding{
				Maintenance: true,
				Watcher:     w.Name(),
				Category:    model.CategoryHelm,
				Severity:    model.SeverityWarning,
				Cluster:     gitRel.Cluster,
				Namespace:   gitRel.Namespace,
				Service:     gitRel.Name,
				Resource:    fmt.Sprintf("HelmRelease %s/%s", gitRel.Namespace, gitRel.Name),
				Title:       fmt.Sprintf("GitOps vs cluster image tag drift: %s/%s", gitRel.Namespace, gitRel.Name),
				Summary:     fmt.Sprintf("Git (%s) specifies image.tag=%s, live cluster %s reports %s", gitRel.FilePath, gitRel.ImageTag, gitRel.Cluster, live.ImageTag),
				Remediation: "Check Flux reconciliation and HelmRelease upgrade status",
				DetectedAt:  now,
			})
		}
	}

	return findings, errs
}

func summarizeNames(names []string, limit int) string {
	if len(names) <= limit {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(names[:limit], ", "), len(names)-limit)
}

func allEqualValues(m map[string]string) bool {
	var first string
	set := false
	for _, v := range m {
		if !set {
			first = v
			set = true
			continue
		}
		if v != first {
			return false
		}
	}
	return true
}

func formatClusterMap(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, m[k]))
	}
	return strings.Join(parts, ", ")
}
