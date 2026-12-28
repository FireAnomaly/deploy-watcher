package infra

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/anomaly"
	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type ConnectionSpikeWatcher struct {
	cfg     config.Config
	arsenal detect.Arsenal
	mu      sync.Mutex
	backoff map[string]time.Time
}

func NewConnectionSpikeWatcher(cfg config.Config, arsenal detect.Arsenal) *ConnectionSpikeWatcher {
	return &ConnectionSpikeWatcher{cfg: cfg, arsenal: arsenal, backoff: map[string]time.Time{}}
}

// inBackoff reports whether a failing signal is still cooling down. Retrying a
// timed-out range query every scan burns the same expensive work repeatedly.
func (w *ConnectionSpikeWatcher) inBackoff(id string, now time.Time) (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	until, ok := w.backoff[id]
	if !ok {
		return time.Time{}, false
	}
	if !now.Before(until) {
		delete(w.backoff, id)
		return time.Time{}, false
	}
	return until, true
}

func (w *ConnectionSpikeWatcher) setBackoff(id string, now time.Time, delay time.Duration) {
	if delay <= 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.backoff == nil {
		w.backoff = map[string]time.Time{}
	}
	w.backoff[id] = now.Add(delay)
}

func (w *ConnectionSpikeWatcher) clearBackoff(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.backoff, id)
}

func (w *ConnectionSpikeWatcher) Name() string {
	return "connections"
}

type connectionSignalSpec struct {
	id           string
	title        string
	expr         string
	unit         string
	minFloor     float64
	critFloor    float64
	serviceLabel string
	resourceKeys []string
	affectedBy   func(labels map[string]string) string
	remediation  string
	enrichTraces bool
	// infoOnly keeps a low-level counter visible in reports/digest without
	// paging: client read/write errors are often transient and should be
	// confirmed by consumer lag or a stalled partition.
	infoOnly bool
}

func (w *ConnectionSpikeWatcher) Run(ctx context.Context, now time.Time) ([]model.Finding, []model.WatcherError) {
	mode := w.cfg.Connections.EffectiveMode()
	if mode == config.ModeOff || mode == config.ModeEnrichment {
		return nil, nil
	}
	var findings []model.Finding
	var errs []model.WatcherError

	c := w.cfg.Connections
	start := now.Add(-c.BaselineWindow.Duration)
	step := baselineStep(c)
	spikeCfg := anomaly.SpikeConfig{
		CurrentWindow: c.CurrentWindow.Duration,
		ZWarn:         c.ZWarn,
		ZCrit:         c.ZCrit,
		RatioWarn:     c.RatioWarn,
		RatioCrit:     c.RatioCrit,
	}

	// Rate each counter independently, then union the per-metric results.
	// rate() drops __name__ and binary operators ignore it when matching, so
	// a name-matched union cannot keep sources apart: `or on (__name__)`
	// collapses every source onto one empty match key. VictoriaMetrics then
	// evaluates it as a cross join over all series — a 1.7k-series query
	// took 343s and filled the select queue. A synthetic source label keeps
	// the union linear and still merges into the same aggregation groups.
	specs := connectionSignalSpecs()
	// Freshness lookups are memoised per signal: they only run once a spike
	// triggered, and every series of that signal shares the same query.
	live := map[string]*liveCache{}

	for _, spec := range specs {
		if until, cooling := w.inBackoff(spec.id, now); cooling {
			errs = append(errs, model.WatcherError{
				Watcher: w.Name(),
				Stage:   spec.id,
				Error:   fmt.Sprintf("query backoff after repeated failure until %s", until.UTC().Format(time.RFC3339)),
			})
			continue
		}
		seriesList, err := w.arsenal.Prometheus.QueryRange(ctx, spec.expr, start, now, step)
		if err != nil {
			w.setBackoff(spec.id, now, c.QueryBackoff.Duration)
			errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: spec.id, Error: err.Error()})
			continue
		}
		w.clearBackoff(spec.id)
		for _, series := range seriesList {
			cl := series.Metric["cluster"]
			if cl == "" {
				// A series without a cluster label cannot be attributed to a
				// real workload; alerting on it produces misattributed pages.
				continue
			}
			if !w.clusterAllowed(cl) {
				continue
			}
			sc := spikeCfg
			sc.MinFloor = spec.minFloor
			sc.CritFloor = spec.critFloor
			res := anomaly.DetectSpike(series.Samples, now, sc)
			if !res.Triggered {
				continue
			}
			if selectors := liveMetricsBySignal[spec.id]; len(selectors) > 0 && c.LivenessWindow.Duration > 0 {
				lc := live[spec.id]
				if lc == nil {
					lc = &liveCache{}
					lc.samples, lc.err = w.arsenal.Prometheus.QueryInstant(ctx, livenessExpr(selectors, c.LivenessWindow.Duration), now)
					live[spec.id] = lc
				}
				if lc.err != nil {
					// Fail open: a broken freshness query must not hide a real
					// spike. The failure itself stays visible to the digest.
					errs = append(errs, model.WatcherError{
						Watcher: w.Name(),
						Stage:   spec.id + ":liveness",
						Error:   lc.err.Error(),
					})
				} else if !hasFreshSample(lc.samples, series.Metric) {
					// The counters stopped being scraped (pod gone, exporter
					// down). rate() keeps extrapolating their final samples
					// until staleness, so this value describes no live workload.
					continue
				}
			}
			sev := model.SeverityWarning
			if res.Level == "critical" {
				sev = model.SeverityCritical
			}
			if spec.infoOnly {
				sev = model.SeverityInfo
			}
			svc := series.Metric[spec.serviceLabel]
			resName := buildResourceName(spec.id, spec.resourceKeys, series.Metric)
			var affectedBy string
			if spec.affectedBy != nil {
				affectedBy = spec.affectedBy(series.Metric)
			}
			if (spec.id == "kafka_connect_errors" || spec.id == "kafka_io_errors") && affectedBy == "" && cl != "" {
				affectedBy = "cluster-kafka-storm:" + cl
			}

			summary := fmt.Sprintf("%s in %s spiked to %.2f %s (peak %.2f, baseline median %.2f, ratio %.1fx, z=%.1f)", resName, cl, res.CurrentLatest, spec.unit, res.CurrentPeak, res.BaselineMedian, res.Ratio, res.ModifiedZScore)
			switch {
			case res.NoBaseline:
				summary = fmt.Sprintf("%s in %s burst to %.2f %s (peak %.2f, new active series without prior baseline)", resName, cl, res.CurrentLatest, spec.unit, res.CurrentPeak)
			case res.FlatBaseline:
				// With a zero baseline, z and ratio both reduce to
				// evalVal/(MinFloor*0.25); printing them as independent
				// evidence misleads the reader.
				summary = fmt.Sprintf("%s in %s spiked to %.2f %s (peak %.2f, baseline flat at zero)", resName, cl, res.CurrentLatest, spec.unit, res.CurrentPeak)
			}
			if id := spikeSeriesIdentity(series.Metric, spec.resourceKeys); id != "" {
				summary += " [" + id + "]"
			}

			fp := model.ComputeFingerprint("connections", spec.id, cl, resName)
			if spec.id == "container_net_drops" {
				fp = model.ComputeFingerprint("connections", spec.id, cl, series.Metric["namespace"], podWorkloadName(series.Metric["pod"]))
			}
			details := map[string]string{"reason": res.Reason}
			if !res.FlatBaseline {
				details["zscore"] = fmt.Sprintf("%.2f", res.ModifiedZScore)
				details["ratio"] = fmt.Sprintf("%.2fx", res.Ratio)
			}
			f := model.Finding{
				Fingerprint:   fp,
				Watcher:       w.Name(),
				Category:      model.CategoryConnection,
				Severity:      sev,
				Cluster:       cl,
				Namespace:     series.Metric["namespace"],
				Service:       svc,
				Resource:      resName,
				Title:         fmt.Sprintf("%s (%s)", spec.title, resName),
				Summary:       summary,
				Remediation:   spec.remediation,
				AffectedByKey: affectedBy,
				Labels:        copyLabels(series.Metric),
				DetectedAt:    now,
				Evidence: []model.Evidence{{
					Signal:        "prometheus",
					Metric:        spec.id,
					Query:         spec.expr,
					CurrentValue:  new(res.CurrentPeak),
					BaselineValue: new(res.BaselineMedian),
					Unit:          spec.unit,
					URL:           w.arsenal.Prometheus.ExploreURL(spec.expr, c.BaselineWindow.Duration),
					Details:       details,
				}},
			}

			if spec.enrichTraces && svc != "" && w.arsenal.Tempo != nil {
				traceQL := fmt.Sprintf(`{ resource.service.name = %q && status = error }`, svc)
				if traces, tErr := w.arsenal.Tempo.Search(ctx, traceQL, now.Add(-20*time.Minute), now, 3); tErr == nil && len(traces) > 0 {
					samples := make([]string, 0, len(traces))
					for _, tr := range traces {
						samples = append(samples, fmt.Sprintf("trace=%s op=%s dur=%dms", tr.TraceID, tr.RootTraceName, tr.DurationMs))
					}
					f.Evidence = append(f.Evidence, model.Evidence{
						Signal:  "tempo",
						Query:   traceQL,
						Samples: samples,
						URL:     w.arsenal.Tempo.ExploreURL(traceQL, 20*time.Minute),
					})
				}
			}

			f.EnsureIDs()
			findings = append(findings, f)
		}
	}

	// Loki LogQL connection-error burst detection across configured namespaces.
	if c.LokiEnabled && w.arsenal.Loki != nil {
		lokiFindings, lokiErrs := w.detectLokiConnectionBursts(ctx, now)
		findings = append(findings, lokiFindings...)
		errs = append(errs, lokiErrs...)
	}

	findings = synthesizeClusterStorms(findings, now, c.KafkaBrokerHosts)
	if mode == config.ModeDigest {
		for i := range findings {
			findings[i].DigestOnly = true
		}
	}
	return findings, errs
}

// EnrichServiceConnections runs lightweight, service-scoped connection checks
// on demand (used when degradation or PostPushDiff already detected an issue).
func EnrichServiceConnections(ctx context.Context, cfg config.Config, ars detect.Arsenal, cluster, namespace, service string, start, end time.Time) []string {
	if cfg.Connections.EffectiveMode() == config.ModeOff || service == "" {
		return nil
	}
	if end.IsZero() {
		end = time.Now().UTC()
	}
	if start.IsZero() || !start.Before(end) {
		start = end.Add(-10 * time.Minute)
	}
	win := promRange(end.Sub(start))
	var out []string
	if ars.Prometheus != nil {
		grpcExpr := fmt.Sprintf(`sum(rate(rpc_client_call_duration_seconds_count{cluster=%q,job=%q,rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}[%s])) + sum(rate(rpc_server_call_duration_seconds_count{cluster=%q,job=%q,rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}[%s]))`, cluster, service, win, cluster, service, win)
		if samples, err := ars.Prometheus.QueryInstant(ctx, grpcExpr, end); err == nil && len(samples) > 0 && samples[0].Value > 0.01 {
			out = append(out, fmt.Sprintf("gRPC UNAVAILABLE/DEADLINE: %.2f/s", samples[0].Value))
		}
		kafkaExpr := fmt.Sprintf(`sum(rate(kafkax_producer_errors_total{cluster=%q,job=%q}[%s])) + sum(rate(kafkax_consumer_errors_total{cluster=%q,job=%q}[%s]))`, cluster, service, win, cluster, service, win)
		if samples, err := ars.Prometheus.QueryInstant(ctx, kafkaExpr, end); err == nil && len(samples) > 0 && samples[0].Value > 0.01 {
			out = append(out, fmt.Sprintf("Kafka client errors: %.2f/s", samples[0].Value))
		}
		dbExpr := fmt.Sprintf(`sum(rate(go_sql_stats_connections_wait_count{cluster=%q,job=%q}[%s]))`, cluster, service, win)
		if samples, err := ars.Prometheus.QueryInstant(ctx, dbExpr, end); err == nil && len(samples) > 0 && samples[0].Value > 0.01 {
			out = append(out, fmt.Sprintf("DB pool waits: %.2f/s", samples[0].Value))
		}
	}
	if ars.Loki != nil && cfg.Connections.LokiEnabled && namespace != "" {
		lokiExpr := fmt.Sprintf(`sum(count_over_time({cluster=%q, namespace=%q, service_name=%q, level!~"(?i)info|debug|trace"} |~ %q [%s]))`, cluster, namespace, service, lokiConnErrorRegex, win)
		if samples, err := ars.Loki.QueryMetricInstant(ctx, lokiExpr, end); err == nil && len(samples) > 0 && samples[0].Value >= 1 {
			out = append(out, fmt.Sprintf("Loki connection errors: %.0f in %s", samples[0].Value, win))
		}
	}
	return out
}

const lokiConnErrorRegex = `(?i)(connection refused|connection reset|broken pipe|unexpected EOF|i/o timeout|Client\.Timeout exceeded|context deadline exceeded|dial tcp|no such host|too many connections|pool exhausted|TLS handshake|upstream timed out)`

// lokiServiceFilter returns an anchored alternation of the service names in
// the current window, or "" when the query should stay unfiltered: no names,
// or too many for the regex to meaningfully narrow Loki's stream scan.
func lokiServiceFilter(samples []clients.VectorSample) string {
	seen := make(map[string]struct{}, len(samples))
	names := make([]string, 0, len(samples))
	for _, s := range samples {
		name := s.Metric["service_name"]
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, regexp.QuoteMeta(name))
	}
	if len(names) == 0 || len(names) > 64 {
		return ""
	}
	sort.Strings(names)
	return strings.Join(names, "|")
}

func (w *ConnectionSpikeWatcher) detectLokiConnectionBursts(ctx context.Context, now time.Time) ([]model.Finding, []model.WatcherError) {
	var findings []model.Finding
	var errs []model.WatcherError

	nsRegex := strings.Join(w.cfg.Connections.LokiNamespaces, "|")
	if nsRegex == "" {
		nsRegex = "default|ingress-nginx|flux-system"
	}

	for _, cl := range w.cfg.Agent.Clusters {
		if cl == "monitoring" {
			continue
		}
		curExpr := fmt.Sprintf(`sum by (namespace, service_name) (count_over_time({cluster=%q, namespace=~%q, level!~"(?i)info|debug|trace"} |~ %q [5m]))`, cl, nsRegex, lokiConnErrorRegex)
		curVec, err := w.arsenal.Loki.QueryMetricInstant(ctx, curExpr, now)
		if err != nil {
			errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "loki_connect_cur_" + cl, Error: err.Error()})
			continue
		}
		if len(curVec) == 0 {
			continue
		}
		// Only services with current errors need a baseline. The unfiltered
		// 1h scan reads every stream in the three namespaces and cost ~12s on
		// dev; the service filter scales it with the burst, not the log volume.
		baseSelector := fmt.Sprintf(`cluster=%q, namespace=~%q, level!~"(?i)info|debug|trace"`, cl, nsRegex)
		if services := lokiServiceFilter(curVec); services != "" {
			baseSelector += fmt.Sprintf(`, service_name=~%q`, services)
		}
		baseExpr := fmt.Sprintf(`sum by (namespace, service_name) (count_over_time({%s} |~ %q [1h]))`, baseSelector, lokiConnErrorRegex)
		baseVec, err := w.arsenal.Loki.QueryMetricInstant(ctx, baseExpr, now.Add(-5*time.Minute))
		if err != nil {
			errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: "loki_connect_base_" + cl, Error: err.Error()})
			continue
		}

		baseBySvc := map[string]float64{}
		for _, b := range baseVec {
			k := b.Metric["namespace"] + "|" + b.Metric["service_name"]
			baseBySvc[k] = b.Value / 12.0 // average 5m rate over the prior 1h
		}

		for _, s := range curVec {
			if s.Value < 5 {
				continue
			}
			ns, svc := s.Metric["namespace"], s.Metric["service_name"]
			baseAvg := baseBySvc[ns+"|"+svc]
			denom := baseAvg
			if denom < 1 {
				denom = 1
			}
			ratio := s.Value / denom
			if ratio < w.cfg.Connections.RatioWarn {
				continue
			}

			sev := model.SeverityWarning
			if ratio >= w.cfg.Connections.RatioCrit && s.Value >= 20 {
				sev = model.SeverityCritical
			}

			sampleQuery := fmt.Sprintf(`{cluster=%q, namespace=%q, service_name=%q, level!~"(?i)info|debug|trace"} |~ %q`, cl, ns, svc, lokiConnErrorRegex)
			logs, _ := w.arsenal.Loki.QueryLogs(ctx, sampleQuery, now.Add(-10*time.Minute), now, 3)
			var samples []string
			for _, l := range logs {
				line := strings.TrimSpace(l.Line)
				if len(line) > 220 {
					line = line[:220] + "…"
				}
				samples = append(samples, line)
			}

			affectedBy := classifyLokiAffectedBy(cl, ns, svc, samples, w.cfg.Connections.KafkaBrokerHosts)
			f := model.Finding{
				Fingerprint:   model.ComputeFingerprint("connections", "loki_conn_burst", cl, ns, svc),
				Watcher:       w.Name(),
				Category:      model.CategoryConnection,
				Severity:      sev,
				Cluster:       cl,
				Namespace:     ns,
				Service:       svc,
				Resource:      fmt.Sprintf("logs/%s/%s", ns, svc),
				Title:         fmt.Sprintf("Connection error log spike in %s/%s (%.0f in 5m)", ns, svc, s.Value),
				Summary:       fmt.Sprintf("%s/%s in %s logged %.0f connection errors in 5m vs %.1f/5m 1h baseline (%.1fx)", ns, svc, cl, s.Value, baseAvg, ratio),
				Remediation:   "Inspect sample log lines and downstream network/TLS/DNS dependencies",
				AffectedByKey: affectedBy,
				DetectedAt:    now,
				Evidence: []model.Evidence{{
					Signal:        "loki",
					Query:         sampleQuery,
					CurrentValue:  new(s.Value),
					BaselineValue: new(baseAvg),
					Unit:          "logs/5m",
					Samples:       samples,
					URL:           w.arsenal.Loki.ExploreURL(sampleQuery, 30*time.Minute),
				}},
			}
			f.EnsureIDs()
			findings = append(findings, f)
		}
	}

	return findings, errs
}

func classifyLokiAffectedBy(cluster, ns, svc string, samples []string, kafkaBrokerHosts map[string]string) string {
	// Connection-error samples do not reliably identify a Flux source's
	// namespace/name. Keep these incidents separate from identified sources.
	joined := strings.Join(samples, "\n")
	switch {
	case strings.Contains(joined, "unable to open connection to broker") ||
		strings.Contains(joined, "rdkafka") ||
		strings.Contains(joined, ":9092"):
		if host := strings.TrimSpace(kafkaBrokerHosts[cluster]); host != "" {
			return "kafka:" + host
		}
		return "cluster-kafka-storm:" + cluster
	case strings.Contains(joined, "Failed to begin transaction") ||
		strings.Contains(joined, "acquire dedicated connection failed"):
		return "cluster-db-storm:" + cluster
	}
	return ""
}

func synthesizeClusterStorms(findings []model.Finding, now time.Time, kafkaBrokerHosts map[string]string) []model.Finding {
	type stormGroup struct {
		cluster  string
		kind     string // kafka | db
		services map[string]bool
		samples  []string
		indices  []int
	}
	groups := map[string]*stormGroup{}
	for i, f := range findings {
		if f.AffectedByKey == "" {
			continue
		}
		if !strings.HasPrefix(f.AffectedByKey, "cluster-kafka-storm:") && !strings.HasPrefix(f.AffectedByKey, "cluster-db-storm:") {
			continue
		}
		g := groups[f.AffectedByKey]
		if g == nil {
			kind := "kafka"
			if strings.HasPrefix(f.AffectedByKey, "cluster-db-storm:") {
				kind = "db"
			}
			g = &stormGroup{cluster: f.Cluster, kind: kind, services: map[string]bool{}}
			groups[f.AffectedByKey] = g
		}
		if f.Service != "" {
			g.services[f.Service] = true
		}
		g.indices = append(g.indices, i)
		if len(g.samples) < 3 {
			for _, ev := range f.Evidence {
				for _, s := range ev.Samples {
					if len(g.samples) < 3 {
						g.samples = append(g.samples, s)
					}
				}
			}
		}
	}

	for key, g := range groups {
		if len(g.services) < 3 {
			// Isolated failure on 1-2 services: clear synthetic AffectedByKey so they surface standalone.
			for _, idx := range g.indices {
				findings[idx].AffectedByKey = ""
			}
			continue
		}
		title := fmt.Sprintf("Cluster-wide Kafka connection outage in %s (%d services)", g.cluster, len(g.services))
		summary := fmt.Sprintf("%d services in cluster %s simultaneously report Kafka broker connection failures", len(g.services), g.cluster)
		remediation := "Check Kafka broker pod/VM, network/DNS (kafka:9092), and Service/Endpoints in cluster " + g.cluster
		svc := "kafka"
		if g.kind == "db" {
			title = fmt.Sprintf("Cluster-wide DB connection/transaction outage in %s (%d services)", g.cluster, len(g.services))
			summary = fmt.Sprintf("%d services in cluster %s simultaneously report DB connection/transaction failures", len(g.services), g.cluster)
			remediation = "Check DB server/pool availability, max_connections, and external Service Endpoints in cluster " + g.cluster
			svc = "database"
		}
		var evs []model.Evidence
		if len(g.samples) > 0 {
			evs = append(evs, model.Evidence{Signal: "loki", Samples: g.samples})
		}
		rootKey := key
		if g.kind == "kafka" {
			if host := strings.TrimSpace(kafkaBrokerHosts[g.cluster]); host != "" {
				// A multi-service storm merges with the broker-side root cause
				// when the degradation watcher reports one. A lone client spike
				// never claims the configured broker.
				rootKey = "kafka:" + host
				for _, idx := range g.indices {
					findings[idx].AffectedByKey = rootKey
				}
			}
		}
		root := model.Finding{
			Fingerprint:  model.ComputeFingerprint("connections", "cluster_storm", g.cluster, g.kind),
			Watcher:      "connections",
			Category:     model.CategoryConnection,
			Severity:     model.SeverityCritical,
			Cluster:      g.cluster,
			Service:      svc,
			Resource:     key,
			Title:        title,
			Summary:      summary,
			Remediation:  remediation,
			RootCauseKey: rootKey,
			DetectedAt:   now,
			Evidence:     evs,
		}
		root.EnsureIDs()
		findings = append(findings, root)
	}
	return findings
}
func (w *ConnectionSpikeWatcher) clusterAllowed(cl string) bool {
	if cl == "" || cl == "monitoring" {
		return true
	}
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

func buildResourceName(fallback string, keys []string, metric map[string]string) string {
	var parts []string
	for _, k := range keys {
		if v := metric[k]; v != "" {
			parts = append(parts, v)
		}
	}
	if len(parts) == 0 {
		return fallback
	}
	return strings.Join(parts, "/")
}

// spikeSeriesIdentity renders the labels that identify the actual workload
// behind an aggregated spike, so the cluster label alone cannot mislead:
// the same job name runs in several clusters (dev/staging/production).
func spikeSeriesIdentity(metric map[string]string, skip []string) string {
	skipped := make(map[string]bool, len(skip))
	for _, k := range skip {
		skipped[k] = true
	}
	var parts []string
	for _, k := range []string{"namespace", "pod", "instance", "container", "host", "server"} {
		if skipped[k] {
			continue
		}
		if v := metric[k]; v != "" {
			parts = append(parts, k+"="+v)
		}
	}
	return strings.Join(parts, " ")
}

// baselineStep bounds the number of range steps per signal. A 6h/1m scan
// evaluates 360 steps per signal over high-cardinality container and node
// series; scaling the step keeps one watcher pass from pinning VictoriaMetrics.
func baselineStep(c config.ConnectionsConfig) time.Duration {
	step := c.Step.Duration
	if step <= 0 {
		step = 5 * time.Minute
	}
	if max := c.MaxBaselinePoints; max >= 2 {
		if points := int(c.BaselineWindow.Duration / step); points > max {
			step = c.BaselineWindow.Duration / time.Duration(max)
		}
	}
	if step < 10*time.Second {
		step = 10 * time.Second
	}
	return step
}

func connectionSignalSpecs() []connectionSignalSpec {
	return []connectionSignalSpec{
		{
			id:           "tcp_listen_drops",
			title:        "TCP listen queue drops/overflows spike",
			expr:         `sum by (cluster, instance) (label_replace(rate(node_netstat_TcpExt_ListenDrops[5m]), "endministator_src", "node_netstat_TcpExt_ListenDrops", "", "") or label_replace(rate(node_netstat_TcpExt_ListenOverflows[5m]), "endministator_src", "node_netstat_TcpExt_ListenOverflows", "", ""))`,
			unit:         "drops/s",
			minFloor:     0.05,
			critFloor:    1.0,
			resourceKeys: []string{"instance"},
			remediation:  "Check accept queue / somaxconn and overloaded listening processes on host",
		},
		{
			id:           "tcp_syn_retrans",
			title:        "TCP SYN retransmissions spike",
			expr:         `sum by (cluster, instance) (rate(node_netstat_TcpExt_TCPSynRetrans[5m]))`,
			unit:         "retrans/s",
			minFloor:     0.5,
			critFloor:    5.0,
			resourceKeys: []string{"instance"},
			remediation:  "Check network packet loss, firewall drops, or unreachable downstream endpoints",
		},
		{
			id:           "tcp_timeouts",
			title:        "TCP connection timeouts spike",
			expr:         `sum by (cluster, instance) (rate(node_netstat_TcpExt_TCPTimeouts[5m]))`,
			unit:         "timeouts/s",
			minFloor:     1.0,
			critFloor:    10.0,
			resourceKeys: []string{"instance"},
			remediation:  "Check packet loss, asymmetric routing, or stalled peers on host",
		},
		{
			id:           "tcp_out_rsts",
			title:        "TCP outbound RST burst",
			expr:         `sum by (cluster, instance) (rate(node_netstat_Tcp_OutRsts[5m]))`,
			unit:         "rst/s",
			minFloor:     10.0,
			critFloor:    50.0,
			resourceKeys: []string{"instance"},
			remediation:  "Investigate connection churn, crashed backends, or rejected ports on host",
		},
		{
			id:           "tcp_in_errs_rcv_drop",
			title:        "TCP receive errors / RcvQ drops spike",
			expr:         `sum by (cluster, instance) (label_replace(rate(node_netstat_Tcp_InErrs[5m]), "endministator_src", "node_netstat_Tcp_InErrs", "", "") or label_replace(rate(node_netstat_TcpExt_TCPRcvQDrop[5m]), "endministator_src", "node_netstat_TcpExt_TCPRcvQDrop", "", ""))`,
			unit:         "errs/s",
			minFloor:     0.1,
			critFloor:    2.0,
			resourceKeys: []string{"instance"},
			remediation:  "Check socket buffer exhaustion and network interface errors on host",
		},
		{
			id:           "conntrack_drops",
			title:        "Netfilter conntrack packet drops / insert failures spike",
			expr:         `sum by (cluster, instance) (label_replace(rate(node_nf_conntrack_stat_drop[5m]), "endministator_src", "node_nf_conntrack_stat_drop", "", "") or label_replace(rate(node_nf_conntrack_stat_early_drop[5m]), "endministator_src", "node_nf_conntrack_stat_early_drop", "", "") or label_replace(rate(node_nf_conntrack_stat_insert_failed[5m]), "endministator_src", "node_nf_conntrack_stat_insert_failed", "", ""))`,
			unit:         "drops/s",
			minFloor:     0.1,
			critFloor:    2.0,
			resourceKeys: []string{"instance"},
			affectedBy: func(m map[string]string) string {
				return fmt.Sprintf("conntrack:%s:%s", m["cluster"], m["instance"])
			},
			remediation: "Check conntrack table exhaustion and bursty short-lived connections",
		},
		{
			id:           "container_net_drops",
			title:        "Pod network errors/drops spike",
			expr:         `sum by (cluster, namespace, pod) (label_replace(rate(container_network_receive_errors_total[5m]), "endministator_src", "container_network_receive_errors_total", "", "") or label_replace(rate(container_network_transmit_errors_total[5m]), "endministator_src", "container_network_transmit_errors_total", "", "") or label_replace(rate(container_network_receive_packets_dropped_total[5m]), "endministator_src", "container_network_receive_packets_dropped_total", "", "") or label_replace(rate(container_network_transmit_packets_dropped_total[5m]), "endministator_src", "container_network_transmit_packets_dropped_total", "", ""))`,
			unit:         "pkt/s",
			minFloor:     0.5,
			critFloor:    5.0,
			serviceLabel: "pod",
			resourceKeys: []string{"namespace", "pod"},
			remediation:  "Inspect pod node network interface, CNI (Calico), and traffic spikes",
		},
		{
			id:           "grpc_client_connect_errors",
			title:        "gRPC client UNAVAILABLE / DEADLINE_EXCEEDED spike",
			expr:         `sum by (cluster, job, instance, rpc_response_status_code) (rate(rpc_client_call_duration_seconds_count{job!~"integrations/.*", rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}[5m]))`,
			unit:         "err/s",
			minFloor:     0.05,
			critFloor:    0.5,
			serviceLabel: "job",
			resourceKeys: []string{"job", "rpc_response_status_code"},
			remediation:  "Check target gRPC service health, DNS/kube-proxy, and client deadlines",
			enrichTraces: true,
		},
		{
			id:           "grpc_server_unavailable_timeout",
			title:        "gRPC server UNAVAILABLE / DEADLINE_EXCEEDED spike",
			expr:         `sum by (cluster, job, instance, rpc_response_status_code) (rate(rpc_server_call_duration_seconds_count{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*", rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}[5m]))`,
			unit:         "err/s",
			minFloor:     0.05,
			critFloor:    0.5,
			serviceLabel: "job",
			resourceKeys: []string{"job", "rpc_response_status_code"},
			remediation:  "Check server saturation, downstream DB/Kafka stalls, and Tempo traces",
			enrichTraces: true,
		},
		{
			id:           "kafka_connect_errors",
			title:        "Kafka client connection errors spike",
			expr:         `60 * sum by (cluster, job, instance) (rate(messaging_kafka_connect_errors_count_total[5m]))`,
			unit:         "err/min",
			minFloor:     1.0,
			critFloor:    10.0,
			serviceLabel: "job",
			resourceKeys: []string{"job"},
			remediation:  "Check Kafka broker reachability, DNS, SASL/TLS, and network between cluster and Kafka",
		},
		{
			id:           "kafka_io_errors",
			title:        "Kafka client read/write errors spike",
			expr:         `60 * sum by (cluster, job, instance) (label_replace(rate(messaging_kafka_read_errors_count_total[5m]), "endministator_src", "messaging_kafka_read_errors_count_total", "", "") or label_replace(rate(messaging_kafka_write_errors_count_total[5m]), "endministator_src", "messaging_kafka_write_errors_count_total", "", ""))`,
			unit:         "err/min",
			minFloor:     2.0,
			critFloor:    15.0,
			serviceLabel: "job",
			resourceKeys: []string{"job"},
			// Read/write error counters include transient per-request errors.
			// Alert on consumer lag or kafkax_consumer_partition_stalled; keep
			// this visible as info for diagnosis.
			infoOnly:    true,
			remediation: "Check Kafka broker stability, socket resets, and batch/timeout configuration; confirm consumer lag or a stalled partition before paging",
		},
		{
			id:           "db_pool_waits",
			title:        "DB connection pool wait spike",
			expr:         `sum by (cluster, service, namespace) (rate(db_pool_wait_count_total[5m]))`,
			unit:         "waits/s",
			minFloor:     0.2,
			critFloor:    2.0,
			serviceLabel: "service",
			resourceKeys: []string{"namespace", "service"},
			remediation:  "Pool exhausted: check slow SQL queries, transaction leaks, and MaxOpenConns",
			enrichTraces: true,
		},
		{
			id:    "db_sql_waits_timeouts",
			title: "SQL / Redis connection wait & timeout spike",
			// Wait rates are exporter aliases: prefer the first available alias
			// for each exact non-name labelset, retaining differently labelled pools.
			// Timeouts remain additive and are unioned by source name, not pool labels.
			expr:         `sum by (cluster, job) (label_replace((rate(db_sql_connection_wait_total[5m]) or rate(go_sql_wait_count_total[5m]) or rate(go_sql_connections_wait_count_total[5m])), "endministator_src", "sql_waits", "", "") or label_replace(rate(db_client_connections_timeouts[5m]), "endministator_src", "db_client_connections_timeouts", "", ""))`,
			unit:         "waits/s",
			minFloor:     0.2,
			critFloor:    2.0,
			serviceLabel: "job",
			resourceKeys: []string{"job"},
			remediation:  "Check DB/Redis pool limits, connection leaks, and MySQL lock contention",
			enrichTraces: true,
		},
		{
			id:           "mysql_aborted_connects",
			title:        "MySQL aborted/error connections spike",
			expr:         `60 * sum by (cluster, host) (label_replace(rate(mysql_global_status_aborted_connects[5m]), "endministator_src", "mysql_global_status_aborted_connects", "", "") or label_replace(rate(mysql_global_status_connection_errors_total[5m]), "endministator_src", "mysql_global_status_connection_errors_total", "", ""))`,
			unit:         "err/min",
			minFloor:     2.0,
			critFloor:    15.0,
			serviceLabel: "host",
			resourceKeys: []string{"host"},
			remediation:  "Check MySQL max_connections, client auth/timeouts, and network stability",
		},
		{
			id:           "caddy_502_504_or_errors",
			title:        "Caddy proxy connection / upstream 502-504 spike",
			expr:         `sum by (cluster, server) (label_replace(rate(caddy_http_request_errors_total[5m]), "endministator_src", "caddy_http_request_errors_total", "", "") or label_replace(rate(caddy_http_request_duration_seconds_count{code=~"502|503|504"}[5m]), "endministator_src", "caddy_http_request_duration_seconds_count", "", ""))`,
			unit:         "err/s",
			minFloor:     0.05,
			critFloor:    1.0,
			serviceLabel: "server",
			resourceKeys: []string{"server"},
			remediation:  "Check upstream service availability behind Caddy",
		},
		{
			id:           "vm_promscrape_dial_errors",
			title:        "VictoriaMetrics scrape dial/read/write error spike",
			expr:         `sum by (cluster, instance) (label_replace(rate(vm_promscrape_dial_errors_total[5m]), "endministator_src", "vm_promscrape_dial_errors_total", "", "") or label_replace(rate(vm_promscrape_conn_read_errors_total[5m]), "endministator_src", "vm_promscrape_conn_read_errors_total", "", "") or label_replace(rate(vm_promscrape_conn_write_errors_total[5m]), "endministator_src", "vm_promscrape_conn_write_errors_total", "", ""))`,
			unit:         "err/s",
			minFloor:     0.05,
			critFloor:    0.5,
			resourceKeys: []string{"instance"},
			remediation:  "Check network reachability from VictoriaMetrics to external exporters",
		},
		{
			id:           "smtp_dial_errors",
			title:        "SMTP dial connection errors spike",
			expr:         `60 * sum by (cluster, job) (rate(mailing_smtp_dial_errors_total[5m]))`,
			unit:         "err/min",
			minFloor:     1.0,
			critFloor:    10.0,
			serviceLabel: "job",
			resourceKeys: []string{"job"},
			remediation:  "Check external SMTP relay reachability and TLS/port access",
		},
	}
}

// liveCache memoises one signal's freshness lookup inside a single scan.
type liveCache struct {
	samples []clients.VectorSample
	err     error
}

// liveMetricsBySignal lists the raw counters behind every connection signal.
// A spike is only trusted while at least one of them still produces samples:
// rate() extrapolates the final samples of a series that stopped being
// scraped (deleted pod, unreachable exporter) until staleness expires, which
// turns a terminated workload's dying counter into an ever-growing phantom
// rate. A signal without an entry here is not gated.
var liveMetricsBySignal = map[string][]string{
	"tcp_listen_drops":     {"node_netstat_TcpExt_ListenDrops", "node_netstat_TcpExt_ListenOverflows"},
	"tcp_syn_retrans":      {"node_netstat_TcpExt_TCPSynRetrans"},
	"tcp_timeouts":         {"node_netstat_TcpExt_TCPTimeouts"},
	"tcp_out_rsts":         {"node_netstat_Tcp_OutRsts"},
	"tcp_in_errs_rcv_drop": {"node_netstat_Tcp_InErrs", "node_netstat_TcpExt_TCPRcvQDrop"},
	"conntrack_drops": {
		"node_nf_conntrack_stat_drop",
		"node_nf_conntrack_stat_early_drop",
		"node_nf_conntrack_stat_insert_failed",
	},
	"container_net_drops": {
		"container_network_receive_errors_total",
		"container_network_transmit_errors_total",
		"container_network_receive_packets_dropped_total",
		"container_network_transmit_packets_dropped_total",
	},
	"grpc_client_connect_errors": {
		`rpc_client_call_duration_seconds_count{job!~"integrations/.*", rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}`,
	},
	"grpc_server_unavailable_timeout": {
		`rpc_server_call_duration_seconds_count{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*", rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}`,
	},
	"kafka_connect_errors":  {"messaging_kafka_connect_errors_count_total"},
	"kafka_io_errors":       {"messaging_kafka_read_errors_count_total", "messaging_kafka_write_errors_count_total"},
	"db_pool_waits":         {"db_pool_wait_count_total"},
	"db_sql_waits_timeouts": {"db_sql_connection_wait_total", "go_sql_wait_count_total", "go_sql_connections_wait_count_total", "db_client_connections_timeouts"},
	"mysql_aborted_connects": {
		"mysql_global_status_aborted_connects",
		"mysql_global_status_connection_errors_total",
	},
	"caddy_502_504_or_errors": {
		"caddy_http_request_errors_total",
		`caddy_http_request_duration_seconds_count{code=~"502|503|504"}`,
	},
	"vm_promscrape_dial_errors": {
		"vm_promscrape_dial_errors_total",
		"vm_promscrape_conn_read_errors_total",
		"vm_promscrape_conn_write_errors_total",
	},
	"smtp_dial_errors": {"mailing_smtp_dial_errors_total"},
}

// livenessExpr keeps only series whose counters produced a sample inside the
// window; count_over_time counts samples regardless of their value, so idle
// but scraped counters stay considered alive.
func livenessExpr(selectors []string, window time.Duration) string {
	parts := make([]string, 0, len(selectors))
	for _, selector := range selectors {
		parts = append(parts, fmt.Sprintf("count_over_time(%s[%s]) > 0", selector, window))
	}
	return strings.Join(parts, " or ")
}

// hasFreshSample reports whether any live series carries every non-empty
// label of the spiking series, i.e. the same exporter instance is still up.
func hasFreshSample(live []clients.VectorSample, spike map[string]string) bool {
	for _, sample := range live {
		if labelsContain(sample.Metric, spike) {
			return true
		}
	}
	return false
}

func labelsContain(live, spike map[string]string) bool {
	for key, want := range spike {
		if key == "__name__" || want == "" {
			continue
		}
		if live[key] != want {
			return false
		}
	}
	return true
}
