package releases

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/detect/applications"
	"github.com/FireAnomaly/deploy-watcher/internal/detect/infra"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type LogFamilyDiff struct {
	Kind          string
	ErrorType     string
	Diagnostic    string
	BaselineCount int
	PostCount     int
	Ratio         float64
	TraceIDs      []string
}

type ServiceDiff struct {
	Service           TrackedService
	Restarts          int
	OOMKilled         bool
	WaitingReasons    []string
	UnavailablePods   int
	LogDiffs          []LogFamilyDiff
	GRPCErrorBasePct  float64
	GRPCErrorPostPct  float64
	GRPCErrorSpiked   bool
	GRPCP95BaseMs     float64
	GRPCP95PostMs     float64
	GRPCP95Degraded   bool
	MemoryGrowthPct   float64
	MemoryGrowthMB    float64
	MemoryLeaking     bool
	TraceSample       string
	TraceExploreURL   string
	PyroscopeTopFunc  string
	ConnectionSamples []string
	HasProblems       bool
	Critical          bool
}

type ReleaseDiffReport struct {
	HasProblems bool
	Critical    bool
	Services    []ServiceDiff
	Errors      []string
}

func EvaluateFastCheck(ctx context.Context, cfg config.Config, ars detect.Arsenal, known map[string]KnownLogFamily, rel *TrackedRelease, now time.Time) ReleaseDiffReport {
	baseStart := rel.AppliedAt.Add(-cfg.Releases.BaselineStart.Duration)
	baseEnd := rel.AppliedAt.Add(-cfg.Releases.BaselineEnd.Duration)
	postStart := rel.AppliedAt
	postEnd := now
	return evaluateWindows(ctx, cfg, ars, known, rel, baseStart, baseEnd, postStart, postEnd, true)
}

func EvaluatePostPushDiff(ctx context.Context, cfg config.Config, ars detect.Arsenal, known map[string]KnownLogFamily, rel *TrackedRelease, now time.Time) ReleaseDiffReport {
	baseStart := rel.AppliedAt.Add(-cfg.Releases.BaselineStart.Duration)
	baseEnd := rel.AppliedAt.Add(-cfg.Releases.BaselineEnd.Duration)
	postStart := rel.AppliedAt.Add(cfg.Releases.PostStart.Duration)
	postEnd := rel.AppliedAt.Add(cfg.Releases.FullCheckAt.Duration)
	if postEnd.After(now) {
		postEnd = now
	}
	return evaluateWindows(ctx, cfg, ars, known, rel, baseStart, baseEnd, postStart, postEnd, false)
}

func evaluateWindows(ctx context.Context, cfg config.Config, ars detect.Arsenal, known map[string]KnownLogFamily, rel *TrackedRelease, baseStart, baseEnd, postStart, postEnd time.Time, fast bool) ReleaseDiffReport {
	var rep ReleaseDiffReport
	postDur := postEnd.Sub(postStart)
	if postDur <= 0 {
		postDur = time.Minute
	}
	baseDur := baseEnd.Sub(baseStart)
	if baseDur <= 0 {
		baseDur = time.Minute
	}

	for _, svc := range rel.Services {
		sd := ServiceDiff{Service: svc}
		podRegex := regexp.QuoteMeta(svc.Name) + "-.*"
		winStr := promDuration(postDur)

		// 1. Pod health (VictoriaMetrics)
		if ars.Prometheus != nil {
			restartsQ := fmt.Sprintf(`sum(increase(kube_pod_container_status_restarts_total{cluster=%q,namespace=%q,pod=~%q}[%s]))`, rel.Cluster, svc.Namespace, podRegex, winStr)
			if samples, err := ars.Prometheus.QueryInstant(ctx, restartsQ, postEnd); err == nil && len(samples) > 0 && samples[0].Value >= 1 {
				sd.Restarts = int(math.Round(samples[0].Value))
				sd.HasProblems = true
				sd.Critical = true
			}
			oomQ := fmt.Sprintf(`max(kube_pod_container_status_last_terminated_reason{cluster=%q,namespace=%q,pod=~%q,reason="OOMKilled"})`, rel.Cluster, svc.Namespace, podRegex)
			if samples, err := ars.Prometheus.QueryInstant(ctx, oomQ, postEnd); err == nil && len(samples) > 0 && samples[0].Value > 0 && sd.Restarts > 0 {
				sd.OOMKilled = true
				sd.HasProblems = true
				sd.Critical = true
			}
			waitQ := fmt.Sprintf(`max by (reason) (kube_pod_container_status_waiting_reason{cluster=%q,namespace=%q,pod=~%q,reason=~"CrashLoopBackOff|ImagePullBackOff|ErrImagePull|CreateContainerConfigError|CreateContainerError"}) > 0`, rel.Cluster, svc.Namespace, podRegex)
			if samples, err := ars.Prometheus.QueryInstant(ctx, waitQ, postEnd); err == nil {
				for _, s := range samples {
					if r := s.Metric["reason"]; r != "" {
						sd.WaitingReasons = append(sd.WaitingReasons, r)
						sd.HasProblems = true
						if r == "CrashLoopBackOff" {
							sd.Critical = true
						}
					}
				}
			}
			availQ := fmt.Sprintf(`max(kube_deployment_spec_replicas{cluster=%q,namespace=%q,deployment=%q}) - max(kube_deployment_status_replicas_available{cluster=%q,namespace=%q,deployment=%q})`, rel.Cluster, svc.Namespace, svc.Name, rel.Cluster, svc.Namespace, svc.Name)
			if samples, err := ars.Prometheus.QueryInstant(ctx, availQ, postEnd); err == nil && len(samples) > 0 && samples[0].Value > 0 {
				sd.UnavailablePods = int(math.Round(samples[0].Value))
				sd.HasProblems = true
				sd.Critical = true
			}
		}

		// 2. Loki log diff (NEW / SPIKE)
		if ars.Loki != nil {
			logQL := fmt.Sprintf(`{cluster=%s,namespace=%s,service_name=%s,level=~"(?i)error|fatal|panic"}`,
				strconv.Quote(rel.Cluster), strconv.Quote(svc.Namespace), strconv.Quote(svc.Name))
			postEntries, postErr := ars.Loki.QueryLogs(ctx, logQL, postStart, postEnd, cfg.Releases.LogMaxEntries)
			baseEntries, baseErr := ars.Loki.QueryLogs(ctx, logQL, baseStart, baseEnd, cfg.Releases.LogMaxEntries)
			if postErr != nil {
				rep.Errors = append(rep.Errors, fmt.Sprintf("%s loki post: %v", svc.Name, postErr))
			} else if baseErr != nil {
				rep.Errors = append(rep.Errors, fmt.Sprintf("%s loki base: %v", svc.Name, baseErr))
			} else {
				sd.LogDiffs = diffLokiFamilies(rel.Cluster, svc.Namespace, svc.Name, baseEntries, postEntries, baseDur, postDur, known, cfg.Releases, postEnd, fast)
				if len(sd.LogDiffs) > 0 {
					sd.HasProblems = true
				}
			}
		}

		// 3. Relative metrics delta (gRPC error rate, gRPC p95 latency, memory growth)
		if ars.Prometheus != nil {
			evaluateServiceMetrics(ctx, cfg.Releases, ars.Prometheus, rel.Cluster, svc.Namespace, svc.Name, podRegex, baseStart, baseEnd, postStart, postEnd, baseDur, postDur, &sd, fast)
		}

		// 4. On-demand enrichment (only when checks 1-3 flagged a problem)
		if sd.HasProblems {
			if ars.Tempo != nil {
				traceQL := fmt.Sprintf(`{ resource.service.name = %q && status = error }`, svc.Name)
				if traces, err := ars.Tempo.Search(ctx, traceQL, postStart, postEnd, 1); err == nil && len(traces) > 0 {
					sd.TraceSample = fmt.Sprintf("%s (%dms)", traces[0].RootTraceName, traces[0].DurationMs)
					sd.TraceExploreURL = ars.Tempo.ExploreURL(traces[0].TraceID, postDur)
				}
			}
			if ars.Pyroscope != nil {
				pq := fmt.Sprintf(`process_cpu:cpu:nanoseconds:cpu:nanoseconds{service_name=%q}`, svc.Name)
				if hots, err := ars.Pyroscope.QueryTopFunctions(ctx, pq, postStart, postEnd, 1); err == nil && len(hots) > 0 {
					sd.PyroscopeTopFunc = fmt.Sprintf("%s (%.1f%%)", hots[0].Function, hots[0].SelfPct)
				}
			}
			sd.ConnectionSamples = infra.EnrichServiceConnections(ctx, cfg, ars, rel.Cluster, svc.Namespace, svc.Name, postStart, postEnd)
		}

		if sd.HasProblems {
			rep.HasProblems = true
		}
		if sd.Critical {
			rep.Critical = true
		}
		rep.Services = append(rep.Services, sd)
	}
	return rep
}

func diffLokiFamilies(cluster, namespace, service string, baseEntries, postEntries []clients.LogEntry, baseDur, postDur time.Duration, known map[string]KnownLogFamily, cfg config.ReleasesConfig, now time.Time, fast bool) []LogFamilyDiff {
	type famAgg struct {
		parsed applications.ParsedEntry
		count  int
		traces []string
	}
	group := func(entries []clients.LogEntry) map[string]*famAgg {
		m := map[string]*famAgg{}
		for _, e := range entries {
			p := applications.ParseLogEntry(e.Line)
			a := m[p.Signature]
			if a == nil {
				a = &famAgg{parsed: p}
				m[p.Signature] = a
			}
			a.count++
			if p.TraceID != "" && len(a.traces) < 3 {
				a.traces = append(a.traces, p.TraceID)
			}
		}
		return m
	}

	baseMap := group(baseEntries)
	postMap := group(postEntries)
	var diffs []LogFamilyDiff
	minSpike := cfg.LogSpikeMinCount
	if fast && minSpike > 3 {
		minSpike = 3
	}
	ratioThresh := cfg.LogSpikeRatio
	if ratioThresh <= 0 {
		ratioThresh = 3.0
	}

	for sig, postFam := range postMap {
		histKey := model.ComputeFingerprint("rel-log", cluster, namespace, service, sig)
		_, inHistory := known[histKey]
		baseFam, inBase := baseMap[sig]
		baseCount := 0
		if inBase {
			baseCount = baseFam.count
		}

		if !inBase && !inHistory {
			if !fast || postFam.count >= 2 {
				diffs = append(diffs, LogFamilyDiff{
					Kind:       "NEW",
					ErrorType:  postFam.parsed.ErrorType,
					Diagnostic: postFam.parsed.Diagnostic,
					PostCount:  postFam.count,
					TraceIDs:   postFam.traces,
				})
			}
		} else {
			baseRate := float64(baseCount) / baseDur.Minutes()
			postRate := float64(postFam.count) / postDur.Minutes()
			if postFam.count >= minSpike && ((baseCount == 0) || (baseRate > 0 && postRate >= baseRate*ratioThresh)) {
				ratio := 0.0
				if baseRate > 0 {
					ratio = postRate / baseRate
				}
				diffs = append(diffs, LogFamilyDiff{
					Kind:          "SPIKE",
					ErrorType:     postFam.parsed.ErrorType,
					Diagnostic:    postFam.parsed.Diagnostic,
					BaselineCount: baseCount,
					PostCount:     postFam.count,
					Ratio:         ratio,
					TraceIDs:      postFam.traces,
				})
			}
		}

		rec, ok := known[histKey]
		if !ok {
			rec = KnownLogFamily{
				Cluster:    cluster,
				Namespace:  namespace,
				Service:    service,
				Signature:  sig,
				ErrorType:  postFam.parsed.ErrorType,
				Diagnostic: postFam.parsed.Diagnostic,
				FirstSeen:  now,
			}
		}
		rec.LastSeen = now
		known[histKey] = rec
	}

	sort.Slice(diffs, func(i, j int) bool {
		if diffs[i].Kind != diffs[j].Kind {
			return diffs[i].Kind < diffs[j].Kind
		}
		return diffs[i].PostCount > diffs[j].PostCount
	})
	return diffs
}

func evaluateServiceMetrics(ctx context.Context, cfg config.ReleasesConfig, prom *clients.PrometheusClient, cluster, namespace, service, podRegex string, baseStart, baseEnd, postStart, postEnd time.Time, baseDur, postDur time.Duration, sd *ServiceDiff, fast bool) {
	baseWin := promDuration(baseDur)
	postWin := promDuration(postDur)

	queryScalar := func(expr string, at time.Time) (float64, bool) {
		samples, err := prom.QueryInstant(ctx, expr, at)
		if err != nil || len(samples) == 0 || math.IsNaN(samples[0].Value) || math.IsInf(samples[0].Value, 0) {
			return 0, false
		}
		return samples[0].Value, true
	}

	// gRPC error rate
	grpcErrQ := func(win string) string {
		return fmt.Sprintf(`100 * sum(rate(rpc_server_call_duration_seconds_count{cluster=%q,job=%q,rpc_method!~"grpc[.](health|reflection)[.].*",rpc_response_status_code=~"UNKNOWN|DEADLINE_EXCEEDED|UNIMPLEMENTED|INTERNAL|UNAVAILABLE|DATA_LOSS"}[%s])) / clamp_min(sum(rate(rpc_server_call_duration_seconds_count{cluster=%q,job=%q,rpc_method!~"grpc[.](health|reflection)[.].*"}[%s])), 1e-6)`,
			cluster, service, win, cluster, service, win)
	}
	grpcErrRPSQ := func(win string) string {
		return fmt.Sprintf(`sum(rate(rpc_server_call_duration_seconds_count{cluster=%q,job=%q,rpc_method!~"grpc[.](health|reflection)[.].*",rpc_response_status_code=~"UNKNOWN|DEADLINE_EXCEEDED|UNIMPLEMENTED|INTERNAL|UNAVAILABLE|DATA_LOSS"}[%s]))`,
			cluster, service, win)
	}

	if postErrPct, ok := queryScalar(grpcErrQ(postWin), postEnd); ok {
		baseErrPct, _ := queryScalar(grpcErrQ(baseWin), baseEnd)
		postErrRPS, _ := queryScalar(grpcErrRPSQ(postWin), postEnd)
		sd.GRPCErrorBasePct = baseErrPct
		sd.GRPCErrorPostPct = postErrPct
		if postErrRPS >= cfg.ErrorRateMinRPS && ((baseErrPct == 0 && postErrPct > 0.5) || (baseErrPct > 0 && postErrPct >= baseErrPct*cfg.ErrorRateRatio)) {
			sd.GRPCErrorSpiked = true
			sd.HasProblems = true
		}
	}

	if fast {
		return
	}

	// gRPC p95 latency (ms)
	grpcP95Q := func(win string) string {
		return fmt.Sprintf(`1000 * histogram_quantile(0.95, sum by (le) (rate(rpc_server_call_duration_seconds_bucket{cluster=%q,job=%q,rpc_method!~"grpc[.](health|reflection)[.].*"}[%s])))`,
			cluster, service, win)
	}
	grpcRPSQ := func(win string) string {
		return fmt.Sprintf(`sum(rate(rpc_server_call_duration_seconds_count{cluster=%q,job=%q,rpc_method!~"grpc[.](health|reflection)[.].*"}[%s]))`,
			cluster, service, win)
	}
	if postP95, ok := queryScalar(grpcP95Q(postWin), postEnd); ok {
		if baseP95, okB := queryScalar(grpcP95Q(baseWin), baseEnd); okB {
			postRPS, _ := queryScalar(grpcRPSQ(postWin), postEnd)
			sd.GRPCP95BaseMs = baseP95
			sd.GRPCP95PostMs = postP95
			delta := postP95 - baseP95
			if postRPS >= cfg.LatencyMinRPS && baseP95 > 0 && delta >= cfg.LatencyMinDeltaMs && postP95 >= baseP95*(1+cfg.LatencyRatioPct/100.0) {
				sd.GRPCP95Degraded = true
				sd.HasProblems = true
			}
		}
	}

	// Memory monotonic growth over Post window
	memQ := fmt.Sprintf(`sum(container_memory_working_set_bytes{cluster=%q,namespace=%q,pod=~%q,container!="",image!=""})`, cluster, namespace, podRegex)
	if series, err := prom.QueryRange(ctx, memQ, postStart, postEnd, 2*time.Minute); err == nil && len(series) > 0 && len(series[0].Samples) >= 4 {
		samples := series[0].Samples
		n := len(samples)
		startAvg := (samples[0].Value + samples[1].Value) / 2
		midIdx := n / 2
		midAvg := samples[midIdx].Value
		endAvg := (samples[n-2].Value + samples[n-1].Value) / 2
		if startAvg > 0 && endAvg > midAvg && midAvg > startAvg {
			growthMB := (endAvg - startAvg) / (1024 * 1024)
			growthPct := 100 * (endAvg - startAvg) / startAvg
			sd.MemoryGrowthMB = growthMB
			sd.MemoryGrowthPct = growthPct
			if growthPct >= cfg.MemoryGrowthWarnPct && growthMB >= cfg.MemoryGrowthMinMB {
				sd.MemoryLeaking = true
				sd.HasProblems = true
			}
		}
	}
}

func promDuration(d time.Duration) string {
	if d <= 0 {
		return "5m"
	}
	if d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	return fmt.Sprintf("%ds", int(d.Seconds()))
}
