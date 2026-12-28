package infra

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type DegradationWatcher struct {
	cfg     config.Config
	arsenal detect.Arsenal
}

func NewDegradationWatcher(cfg config.Config, arsenal detect.Arsenal) *DegradationWatcher {
	return &DegradationWatcher{cfg: cfg, arsenal: arsenal}
}

func (w *DegradationWatcher) Name() string {
	return "degradation"
}

func targetDownExpr(window time.Duration) string {
	return fmt.Sprintf(`max_over_time(up[%s]) == 0`, promRange(window))
}

func nodeDiskHighExpr(warnPct float64, ignores []config.NodeDiskIgnoreRule) string {
	base := `100 * (1 - max by (cluster, instance, mountpoint) (node_filesystem_avail_bytes{fstype!~"tmpfs|ramfs|overlay|squashfs", mountpoint!="/usr"}) / max by (cluster, instance, mountpoint) (node_filesystem_size_bytes{fstype!~"tmpfs|ramfs|overlay|squashfs", mountpoint!="/usr"}))`
	var b strings.Builder
	b.WriteByte('(')
	b.WriteString(base)
	for _, rule := range ignores {
		var matchers []string
		if inst := strings.TrimSpace(rule.Instance); inst != "" {
			matchers = append(matchers, "instance="+strconv.Quote(inst))
		}
		if mp := strings.TrimSpace(rule.MountpointRegex); mp != "" {
			matchers = append(matchers, "mountpoint=~"+strconv.Quote(mp))
		}
		if len(matchers) == 0 {
			continue
		}
		b.WriteString(` unless on (instance, mountpoint) node_filesystem_size_bytes{`)
		b.WriteString(strings.Join(matchers, ", "))
		b.WriteByte('}')
	}
	fmt.Fprintf(&b, `) > %.2f`, warnPct)
	return b.String()
}

func promRange(d time.Duration) string {
	if d <= 0 {
		return "5m"
	}
	if d%time.Hour == 0 {
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	if d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	return fmt.Sprintf("%ds", int(d.Seconds()))
}

type promInstantRule struct {
	stage       string
	expr        string
	unit        string
	buildResult func(s clients.VectorSample, now time.Time) *model.Finding
}

func (w *DegradationWatcher) Run(ctx context.Context, now time.Time) ([]model.Finding, []model.WatcherError) {
	if !w.cfg.Degradation.Enabled || w.cfg.Degradation.Mode == config.ModeOff {
		return nil, nil
	}
	var findings []model.Finding
	var errs []model.WatcherError

	d := w.cfg.Degradation
	lookback := d.Lookback.Duration
	if lookback <= 0 {
		lookback = 24 * time.Hour
	}
	targetDownFor := d.SustainFor.Duration
	if targetDownFor <= 0 {
		targetDownFor = 5 * time.Minute
	}

	rules := []promInstantRule{
		{
			stage: "node_not_ready",
			expr:  `max by (cluster, node) (kube_node_status_condition{condition="Ready", status="true"}) < 1`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, node := s.Metric["cluster"], s.Metric["node"]
				return &model.Finding{
					Watcher:      w.Name(),
					Category:     model.CategoryDegradation,
					Severity:     model.SeverityCritical,
					Cluster:      cl,
					Service:      "kubernetes-node",
					Resource:     "node/" + node,
					Title:        fmt.Sprintf("Kubernetes node NotReady: %s", node),
					Summary:      fmt.Sprintf("Node %s in cluster %s has Ready=False/Unknown", node, cl),
					Remediation:  "Inspect kubelet status, network connectivity, and node events",
					RootCauseKey: fmt.Sprintf("node-down:%s:%s", cl, node),
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "node_cpu_high",
			expr:  fmt.Sprintf(`100 * (1 - avg by (cluster, instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))) > %.2f`, d.NodeCPUWarnPct),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, inst := s.Metric["cluster"], s.Metric["instance"]
				sev := model.SeverityWarning
				if s.Value >= 95 {
					sev = model.SeverityCritical
				}
				return &model.Finding{
					Fingerprint: model.ComputeFingerprint("degradation", "node_cpu_high", cl, inst),
					Watcher:     w.Name(),
					Category:    model.CategoryDegradation,
					Severity:    sev,
					Cluster:     cl,
					Service:     "host",
					Resource:    "host/" + inst,
					Title:       fmt.Sprintf("High host CPU saturation on %s (%.1f%%)", inst, s.Value),
					Summary:     fmt.Sprintf("Host %s in %s is at %.1f%% CPU utilization", inst, cl, s.Value),
					Remediation: "Identify top CPU consumers via node dashboard or Pyroscope",
					DetectedAt:  now,
				}
			},
		},
		{
			stage: "node_mem_high",
			expr:  fmt.Sprintf(`100 * (1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes) > %.2f`, d.NodeMemWarnPct),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, inst := s.Metric["cluster"], s.Metric["instance"]
				sev := model.SeverityWarning
				if s.Value >= 95 {
					sev = model.SeverityCritical
				}
				return &model.Finding{
					Fingerprint: model.ComputeFingerprint("degradation", "node_mem_high", cl, inst),
					Watcher:     w.Name(),
					Category:    model.CategoryDegradation,
					Severity:    sev,
					Cluster:     cl,
					Service:     "host",
					Resource:    "host/" + inst,
					Title:       fmt.Sprintf("High memory utilization on %s (%.1f%%)", inst, s.Value),
					Summary:     fmt.Sprintf("Host %s in %s has %.1f%% memory in use (OOM risk)", inst, cl, s.Value),
					Remediation: "Inspect top memory pods/processes and memory limits",
					DetectedAt:  now,
				}
			},
		},
		{
			stage: "node_disk_high",
			expr:  nodeDiskHighExpr(d.NodeDiskWarnPct, d.NodeDiskIgnore),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, inst, mp := s.Metric["cluster"], s.Metric["instance"], s.Metric["mountpoint"]
				sev := model.SeverityWarning
				if s.Value >= 95 {
					sev = model.SeverityCritical
				}
				return &model.Finding{
					Fingerprint: model.ComputeFingerprint("degradation", "node_disk_high", cl, inst, mp),
					Watcher:     w.Name(),
					Category:    model.CategoryDegradation,
					Severity:    sev,
					Cluster:     cl,
					Service:     "host-disk",
					Resource:    fmt.Sprintf("%s:%s", inst, mp),
					Title:       fmt.Sprintf("Disk usage critical/high on %s %s (%.1f%%)", inst, mp, s.Value),
					Summary:     fmt.Sprintf("%s mountpoint %s in %s is %.1f%% full", inst, mp, cl, s.Value),
					Remediation: "Inspect filesystem usage on this specific mountpoint and identify its largest consumers before choosing cleanup or capacity changes",
					DetectedAt:  now,
				}
			},
		},
		{
			stage: "conntrack_high",
			expr:  fmt.Sprintf(`100 * (node_nf_conntrack_entries / node_nf_conntrack_entries_limit) > %.2f`, d.ConntrackWarnPct),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, inst := s.Metric["cluster"], s.Metric["instance"]
				sev := model.SeverityWarning
				if s.Value >= 92 {
					sev = model.SeverityCritical
				}
				return &model.Finding{
					Fingerprint:  model.ComputeFingerprint("degradation", "conntrack_high", cl, inst),
					Watcher:      w.Name(),
					Category:     model.CategoryDegradation,
					Severity:     sev,
					Cluster:      cl,
					Service:      "conntrack",
					Resource:     "host/" + inst,
					Title:        fmt.Sprintf("Conntrack table saturation on %s (%.1f%%)", inst, s.Value),
					Summary:      fmt.Sprintf("nf_conntrack utilization on %s (%s) reached %.1f%% — risk of packet/connection drops", inst, cl, s.Value),
					Remediation:  "Inspect active connections and raise net.netfilter.nf_conntrack_max if needed",
					RootCauseKey: fmt.Sprintf("conntrack:%s:%s", cl, inst),
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "pod_oom_killed",
			expr:  `max by (cluster, namespace, pod, container) (kube_pod_container_status_last_terminated_reason{reason="OOMKilled"}) * on (cluster, namespace, pod, container) max by (cluster, namespace, pod, container) (increase(kube_pod_container_status_restarts_total[30m])) > 0`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, ns, pod, ctr := s.Metric["cluster"], s.Metric["namespace"], s.Metric["pod"], s.Metric["container"]
				workload := podWorkloadName(pod)
				return &model.Finding{
					Fingerprint:  model.ComputeFingerprint("degradation", "pod_oom_killed", cl, ns, workload, ctr),
					Watcher:      w.Name(),
					Category:     model.CategoryDegradation,
					Severity:     model.SeverityWarning,
					Cluster:      cl,
					Namespace:    ns,
					Service:      ctr,
					Resource:     fmt.Sprintf("pod/%s/%s", ns, pod),
					Title:        fmt.Sprintf("Container OOMKilled: %s/%s (%s)", ns, pod, ctr),
					Summary:      fmt.Sprintf("%s/%s container %s had %.0f restart(s) after OOMKilled in 30m", ns, pod, ctr, s.Value),
					Remediation:  "Increase memory limit or inspect memory profile in Pyroscope",
					RootCauseKey: fmt.Sprintf("workload-fail:%s:%s:%s", cl, ns, workload),
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "pod_waiting",
			expr:  `max by (cluster, namespace, pod, container, reason) (kube_pod_container_status_waiting_reason{reason=~"CrashLoopBackOff|ImagePullBackOff|ErrImagePull|CreateContainerConfigError|CreateContainerError"}) > 0`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, ns, pod, ctr, reason := s.Metric["cluster"], s.Metric["namespace"], s.Metric["pod"], s.Metric["container"], s.Metric["reason"]
				workload := podWorkloadName(pod)
				sev := model.SeverityWarning
				if reason == "CrashLoopBackOff" {
					sev = model.SeverityCritical
				}
				return &model.Finding{
					Fingerprint:  model.ComputeFingerprint("degradation", "pod_waiting", cl, ns, workload, ctr),
					Watcher:      w.Name(),
					Category:     model.CategoryDegradation,
					Severity:     sev,
					Cluster:      cl,
					Namespace:    ns,
					Service:      ctr,
					Resource:     fmt.Sprintf("pod/%s/%s", ns, pod),
					Title:        fmt.Sprintf("Container waiting (%s): %s/%s", reason, ns, pod),
					Summary:      fmt.Sprintf("%s/%s (%s) in %s is stuck in %s", ns, pod, ctr, cl, reason),
					Remediation:  "Inspect pod events and container logs in Loki",
					RootCauseKey: fmt.Sprintf("workload-fail:%s:%s:%s", cl, ns, workload),
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "pod_pending_unknown",
			expr:  `max by (cluster, namespace, pod, phase) (kube_pod_status_phase{phase=~"Pending|Unknown"}) > 0`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, ns, pod, phase := s.Metric["cluster"], s.Metric["namespace"], s.Metric["pod"], s.Metric["phase"]
				workload := podWorkloadName(pod)
				return &model.Finding{
					Fingerprint:   model.ComputeFingerprint("degradation", "pod_pending", cl, ns, workload, phase),
					Watcher:       w.Name(),
					HoldFor:       d.SustainFor.Duration,
					Category:      model.CategoryDegradation,
					Severity:      model.SeverityWarning,
					Cluster:       cl,
					Namespace:     ns,
					Service:       workload,
					Resource:      fmt.Sprintf("pod/%s/%s", ns, pod),
					Title:         fmt.Sprintf("Pod in phase %s: %s/%s", phase, ns, pod),
					Summary:       fmt.Sprintf("Pod %s/%s in cluster %s is in %s phase", ns, pod, cl, phase),
					Remediation:   "Check node capacity, PVC mounts, and scheduler events",
					AffectedByKey: fmt.Sprintf("workload-fail:%s:%s:%s", cl, ns, workload),
					DetectedAt:    now,
				}
			},
		},
		{
			stage: "deployment_unavailable",
			expr:  `(max by (cluster, namespace, deployment) (kube_deployment_spec_replicas) - max by (cluster, namespace, deployment) (kube_deployment_status_replicas_available)) > 0`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, ns, dep := s.Metric["cluster"], s.Metric["namespace"], s.Metric["deployment"]
				return &model.Finding{
					Fingerprint:   model.ComputeFingerprint("degradation", "deployment_unavailable", cl, ns, dep),
					Watcher:       w.Name(),
					HoldFor:       d.SustainFor.Duration,
					Category:      model.CategoryDegradation,
					Severity:      model.SeverityWarning,
					Cluster:       cl,
					Namespace:     ns,
					Service:       dep,
					Resource:      fmt.Sprintf("deployment/%s/%s", ns, dep),
					Title:         fmt.Sprintf("Deployment missing available replicas: %s/%s", ns, dep),
					Summary:       fmt.Sprintf("%s/%s in %s is missing %.0f available replica(s)", ns, dep, cl, s.Value),
					Remediation:   "Check pod readiness probes, OOMKills, and rollout status",
					AffectedByKey: fmt.Sprintf("workload-fail:%s:%s:%s", cl, ns, dep),
					DetectedAt:    now,
				}
			},
		},
		{
			stage: "cpu_throttling",
			expr:  fmt.Sprintf(`100 * sum by (cluster, namespace, pod, container) (rate(container_cpu_cfs_throttled_periods_total{container!=""}[5m])) / clamp_min(sum by (cluster, namespace, pod, container) (rate(container_cpu_cfs_periods_total{container!=""}[5m])), 1e-6) > %.2f`, d.CPUThrottleWarnPct),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, ns, pod, ctr := s.Metric["cluster"], s.Metric["namespace"], s.Metric["pod"], s.Metric["container"]
				workload := podWorkloadName(pod)
				return &model.Finding{
					Fingerprint:  model.ComputeFingerprint("degradation", "cpu_throttling", cl, ns, workload, ctr),
					Watcher:      w.Name(),
					HoldFor:      d.SustainFor.Duration,
					Category:     model.CategoryDegradation,
					Severity:     model.SeverityWarning,
					Cluster:      cl,
					Namespace:    ns,
					Service:      ctr,
					Resource:     fmt.Sprintf("container/%s/%s/%s", ns, pod, ctr),
					Title:        fmt.Sprintf("High CPU throttling: %s/%s (%.1f%%)", ns, ctr, s.Value),
					Summary:      fmt.Sprintf("%s/%s (%s) is throttled on %.1f%% of CFS periods", ns, pod, ctr, s.Value),
					Remediation:  "Raise CPU limits or profile CPU hotspots in Pyroscope",
					RootCauseKey: fmt.Sprintf("cpu-throttle:%s:%s:%s:%s", cl, ns, workload, ctr),
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "pvc_usage_high",
			expr:  fmt.Sprintf(`100 * max by (cluster, namespace, persistentvolumeclaim) (kubelet_volume_stats_used_bytes / kubelet_volume_stats_capacity_bytes) > %.2f`, d.PVCWarnPct),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, ns, pvc := s.Metric["cluster"], s.Metric["namespace"], s.Metric["persistentvolumeclaim"]
				sev := model.SeverityWarning
				if s.Value >= 95 {
					sev = model.SeverityCritical
				}
				return &model.Finding{
					Fingerprint: model.ComputeFingerprint("degradation", "pvc_usage_high", cl, ns, pvc),
					Watcher:     w.Name(),
					Category:    model.CategoryDegradation,
					Severity:    sev,
					Cluster:     cl,
					Namespace:   ns,
					Service:     "storage",
					Resource:    fmt.Sprintf("pvc/%s/%s", ns, pvc),
					Title:       fmt.Sprintf("PVC almost full: %s/%s (%.1f%%)", ns, pvc, s.Value),
					Summary:     fmt.Sprintf("PVC %s/%s in %s is %.1f%% full", ns, pvc, cl, s.Value),
					Remediation: "Expand PVC size or clean persisted data",
					DetectedAt:  now,
				}
			},
		},
		{
			stage: "target_down",
			// One failed scrape is common and recovers on the next scrape.
			// Require the target to stay down for the whole hold window.
			expr: targetDownExpr(targetDownFor),
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, job, inst := s.Metric["cluster"], s.Metric["job"], s.Metric["instance"]
				return &model.Finding{
					Watcher:      w.Name(),
					Category:     model.CategoryObservability,
					Severity:     model.SeverityCritical,
					Cluster:      cl,
					Service:      job,
					Resource:     fmt.Sprintf("target/%s/%s", job, inst),
					Title:        fmt.Sprintf("Scrape target down: %s (%s)", job, inst),
					Summary:      fmt.Sprintf("Target job=%s instance=%s in cluster %s returned up=0", job, inst, cl),
					Remediation:  "Check target process/pod health and Alloy/VictoriaMetrics scrape connectivity",
					RootCauseKey: fmt.Sprintf("target-down:%s:%s", cl, job),
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "caddy_upstream_unhealthy",
			expr:  `caddy_reverse_proxy_upstreams_healthy < 1`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				up := s.Metric["upstream"]
				return &model.Finding{
					Watcher:      w.Name(),
					Category:     model.CategoryObservability,
					Severity:     model.SeverityCritical,
					Cluster:      s.Metric["cluster"],
					Service:      "caddy",
					Resource:     "upstream/" + up,
					Title:        fmt.Sprintf("Monitoring upstream unhealthy in Caddy: %s", up),
					Summary:      fmt.Sprintf("Caddy marks reverse proxy upstream %s as unhealthy", up),
					Remediation:  "Inspect monitoring stack container logs on monitoring VM",
					RootCauseKey: "caddy-upstream:" + up,
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "kafka_broker_down",
			expr:  `max by (host) (kafka_brokers{job="kafka-exporter"}) < 1`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				host := s.Metric["host"]
				return &model.Finding{
					Watcher:      w.Name(),
					Category:     model.CategoryDegradation,
					Severity:     model.SeverityCritical,
					Cluster:      "monitoring",
					Service:      "kafka",
					Resource:     "kafka/" + host,
					Title:        fmt.Sprintf("Kafka broker unavailable on %s", host),
					Summary:      fmt.Sprintf("kafka_brokers on %s reported %.0f", host, s.Value),
					Remediation:  "Check Kafka & ZooKeeper containers on host " + host,
					RootCauseKey: "kafka:" + host,
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "kafka_partition_no_leader",
			expr:  `count by (host, topic) (kafka_topic_partition_leader{job="kafka-exporter"} < 0) > 0`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				host, topic := s.Metric["host"], s.Metric["topic"]
				return &model.Finding{
					Watcher:       w.Name(),
					Category:      model.CategoryDegradation,
					Severity:      model.SeverityCritical,
					Cluster:       "monitoring",
					Service:       "kafka",
					Resource:      "topic/" + topic,
					Title:         fmt.Sprintf("Kafka topic has leaderless partitions: %s", topic),
					Summary:       fmt.Sprintf("%.0f partition(s) of topic %s on %s have no leader", s.Value, topic, host),
					AffectedByKey: "kafka:" + host,
					Remediation:   "Inspect Kafka broker health and partition logs",
					DetectedAt:    now,
				}
			},
		},
		{
			stage: "kafka_lag_growing",
			expr:  `(sum by (host, consumergroup, topic) (clamp_min(kafka_consumergroup_lag{job="kafka-exporter"}, 0)) > 1000) and (sum by (host, consumergroup, topic) (deriv(kafka_consumergroup_lag{job="kafka-exporter"}[15m])) > 0)`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cg, topic := s.Metric["consumergroup"], s.Metric["topic"]
				return &model.Finding{
					Watcher:       w.Name(),
					Category:      model.CategoryDegradation,
					Severity:      model.SeverityWarning,
					Cluster:       "monitoring",
					Service:       cg,
					Resource:      fmt.Sprintf("kafka/%s/%s", cg, topic),
					Title:         fmt.Sprintf("Kafka consumer lag growing: %s (%s)", cg, topic),
					Summary:       fmt.Sprintf("Consumer group %s lag on %s is %.0f and increasing", cg, topic, s.Value),
					AffectedByKey: "kafka:" + s.Metric["host"],
					Remediation:   "Check consumer pod health, DB bottlenecks, or scale consumer replicas",
					DetectedAt:    now,
				}
			},
		},
		{
			stage: "kafka_partition_stalled",
			expr:  `max by (cluster, job, instance) (kafkax_consumer_partition_stalled) > 0`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, job, inst := s.Metric["cluster"], s.Metric["job"], s.Metric["instance"]
				return &model.Finding{
					Watcher:      w.Name(),
					Category:     model.CategoryDegradation,
					Severity:     model.SeverityCritical,
					Cluster:      cl,
					Service:      job,
					Resource:     fmt.Sprintf("kafka/consumer/%s/%s", job, inst),
					Title:        fmt.Sprintf("Kafka consumer partition stalled: %s", job),
					Summary:      fmt.Sprintf("%s in %s has a partition stalled on a record after retries (instance %s)", job, cl, inst),
					RootCauseKey: fmt.Sprintf("kafka-stalled:%s:%s", cl, job),
					Remediation:  "Inspect kafkax logs for 'partition stalled' (topic/partition/offset); fix the handler or move the offset; consider on_failure: dlq",
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "mysql_down_or_replication",
			expr:  `mysql_up == 0 or (max by (host) (mysql_replication_status{job="server-node"}) != 1)`,
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				host := s.Metric["host"]
				return &model.Finding{
					Watcher:      w.Name(),
					Category:     model.CategoryDegradation,
					Severity:     model.SeverityCritical,
					Cluster:      "monitoring",
					Service:      "mysql",
					Resource:     "mysql/" + host,
					Title:        fmt.Sprintf("MySQL down or replication broken on %s", host),
					Summary:      fmt.Sprintf("MySQL check on %s returned %.0f", host, s.Value),
					RootCauseKey: "mysql:" + host,
					Remediation:  "Check mysqld health and SHOW REPLICA STATUS",
					DetectedAt:   now,
				}
			},
		},
		{
			stage: "grpc_server_errors",
			expr:  fmt.Sprintf(`(100 * sum by (cluster, job) (rate(rpc_server_call_duration_seconds_count{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*", rpc_response_status_code=~"UNKNOWN|DEADLINE_EXCEEDED|UNIMPLEMENTED|INTERNAL|UNAVAILABLE|DATA_LOSS"}[5m])) / sum by (cluster, job) (rate(rpc_server_call_duration_seconds_count{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*"}[5m])) > %.2f) and on (cluster, job) sum by (cluster, job) (rate(rpc_server_call_duration_seconds_count{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*", rpc_response_status_code=~"UNKNOWN|DEADLINE_EXCEEDED|UNIMPLEMENTED|INTERNAL|UNAVAILABLE|DATA_LOSS"}[5m])) > 0.05`, d.GRPCErrorRateWarnPct),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, job := s.Metric["cluster"], s.Metric["job"]
				return &model.Finding{
					Fingerprint: model.ComputeFingerprint("degradation", "grpc_server_errors", cl, job),
					Watcher:     w.Name(),
					Category:    model.CategoryDegradation,
					Severity:    model.SeverityCritical,
					Cluster:     cl,
					Service:     job,
					Resource:    "grpc-server/" + job,
					Title:       fmt.Sprintf("gRPC service error rate high: %s (%.1f%%)", job, s.Value),
					Summary:     fmt.Sprintf("%s in %s has %.1f%% server-side gRPC error rate", job, cl, s.Value),
					Remediation: "Inspect failing gRPC methods, Tempo error traces, and service logs",
					DetectedAt:  now,
				}
			},
		},
		{
			stage: "grpc_latency_degraded",
			expr:  fmt.Sprintf(`((histogram_quantile(0.95, sum by (cluster, job, le) (rate(rpc_server_call_duration_seconds_bucket{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*"}[10m]))) > %.2f) or ((histogram_quantile(0.95, sum by (cluster, job, le) (rate(rpc_server_call_duration_seconds_bucket{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*"}[10m]))) > %.2f * quantile_over_time(0.5, (histogram_quantile(0.95, sum by (cluster, job, le) (rate(rpc_server_call_duration_seconds_bucket{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*"}[10m]))))[1d:10m])) and (histogram_quantile(0.95, sum by (cluster, job, le) (rate(rpc_server_call_duration_seconds_bucket{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*"}[10m]))) > %.2f))) and on (cluster, job) sum by (cluster, job) (rate(rpc_server_call_duration_seconds_count{job!~"integrations/.*", rpc_method!~"grpc[.](health|reflection)[.].*"}[10m])) > %.3f`, d.GRPCP95WarnSec, d.GRPCAnomalyMultiplier, d.GRPCP95WarnSec*0+d.GRPCAnomalyMinSec, d.GRPCMinRPS),
			unit:  "s",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, job := s.Metric["cluster"], s.Metric["job"]
				sev := model.SeverityWarning
				if s.Value >= d.GRPCP95WarnSec*2 {
					sev = model.SeverityCritical
				}
				return &model.Finding{
					Fingerprint: model.ComputeFingerprint("degradation", "grpc_latency_degraded", cl, job),
					Watcher:     w.Name(),
					Category:    model.CategoryDegradation,
					Severity:    sev,
					Cluster:     cl,
					Service:     job,
					Resource:    "grpc-latency/" + job,
					Title:       fmt.Sprintf("gRPC p95 latency degraded: %s (%.2fs)", job, s.Value),
					Summary:     fmt.Sprintf("%s in %s has gRPC p95 latency %.2fs (exceeded absolute or 24h baseline threshold)", job, cl, s.Value),
					Remediation: "Check downstream calls in Tempo and CPU/lock hotspots in Pyroscope",
					DetectedAt:  now,
				}
			},
		},
		{
			stage: "caddy_http_5xx_high",
			expr:  fmt.Sprintf(`(100 * sum by (cluster, server) (rate(caddy_http_request_duration_seconds_count{code=~"5.."}[5m])) / clamp_min(sum by (cluster, server) (rate(caddy_http_request_duration_seconds_count[5m])), 1e-6) > %.2f) and on (cluster, server) sum by (cluster, server) (rate(caddy_http_request_duration_seconds_count{code=~"5.."}[5m])) > 0.05`, d.HTTP5xxRateWarnPct),
			unit:  "%",
			buildResult: func(s clients.VectorSample, now time.Time) *model.Finding {
				cl, srv := s.Metric["cluster"], s.Metric["server"]
				return &model.Finding{
					Fingerprint: model.ComputeFingerprint("degradation", "caddy_http_5xx_high", cl, srv),
					Watcher:     w.Name(),
					Category:    model.CategoryDegradation,
					Severity:    model.SeverityCritical,
					Cluster:     cl,
					Service:     "caddy",
					Resource:    "caddy/" + srv,
					Title:       fmt.Sprintf("Caddy HTTP 5xx rate high on %s (%.1f%%)", srv, s.Value),
					Summary:     fmt.Sprintf("Caddy %s returned %.1f%% 5xx responses over 5m", srv, s.Value),
					Remediation: "Inspect Caddy logs and upstream monitoring services",
					DetectedAt:  now,
				}
			},
		},
	}

	_ = lookback // used in Tempo/Pyroscope window decisions below

	for _, r := range rules {
		ruleMode := w.cfg.Degradation.RuleMode(r.stage)
		if ruleMode == config.ModeOff {
			continue
		}
		samples, err := w.arsenal.Prometheus.QueryInstant(ctx, r.expr, now)
		if err != nil {
			errs = append(errs, model.WatcherError{Watcher: w.Name(), Stage: r.stage, Error: err.Error()})
			continue
		}
		for _, s := range samples {
			if !w.clusterAllowed(s.Metric["cluster"]) {
				continue
			}
			f := r.buildResult(s, now)
			if f == nil {
				continue
			}
			if ruleMode == config.ModeDigest {
				f.DigestOnly = true
			}
			f.Evidence = append(f.Evidence, model.Evidence{
				Signal:       "prometheus",
				Query:        r.expr,
				CurrentValue: new(s.Value),
				Unit:         r.unit,
				URL:          w.arsenal.Prometheus.ExploreURL(r.expr, time.Hour),
				Details:      copyLabels(s.Metric),
			})
			if f.Service != "" && (r.stage == "grpc_server_errors" || r.stage == "grpc_latency_degraded" || r.stage == "caddy_http_5xx_high") {
				w.enrichServiceDegradation(ctx, f, now)
			}
			f.EnsureIDs()
			findings = append(findings, *f)
		}
	}

	return findings, errs
}

func (w *DegradationWatcher) enrichServiceDegradation(ctx context.Context, f *model.Finding, now time.Time) {
	if w.cfg.Degradation.EnrichWithTraces && w.arsenal.Tempo != nil {
		traceQL := fmt.Sprintf(`{ resource.service.name = %q && status = error }`, f.Service)
		traces, err := w.arsenal.Tempo.Search(ctx, traceQL, now.Add(-30*time.Minute), now, 3)
		if err == nil && len(traces) > 0 {
			samples := make([]string, 0, len(traces))
			for _, tr := range traces {
				samples = append(samples, fmt.Sprintf("trace=%s op=%s dur=%dms errs=%d", tr.TraceID, tr.RootTraceName, tr.DurationMs, tr.ErrorCount))
			}
			f.Evidence = append(f.Evidence, model.Evidence{
				Signal:  "tempo",
				Query:   traceQL,
				Samples: samples,
				URL:     w.arsenal.Tempo.ExploreURL(traceQL, 30*time.Minute),
			})
		}
	}
	if w.cfg.Degradation.EnrichWithProfiles && w.arsenal.Pyroscope != nil {
		pq := fmt.Sprintf(`process_cpu:cpu:nanoseconds:cpu:nanoseconds{service_name=%q}`, f.Service)
		hots, err := w.arsenal.Pyroscope.QueryTopFunctions(ctx, pq, now.Add(-15*time.Minute), now, 3)
		if err == nil && len(hots) > 0 {
			samples := make([]string, 0, len(hots))
			for _, h := range hots {
				samples = append(samples, fmt.Sprintf("%s (%.1f%% self)", h.Function, h.SelfPct))
			}
			f.Evidence = append(f.Evidence, model.Evidence{
				Signal:  "pyroscope",
				Query:   pq,
				Samples: samples,
			})
		}
	}
	if w.cfg.Connections.EffectiveMode() == config.ModeEnrichment || w.cfg.Connections.EffectiveMode() == config.ModeDigest {
		if connSamples := EnrichServiceConnections(ctx, w.cfg, w.arsenal, f.Cluster, f.Namespace, f.Service, now.Add(-15*time.Minute), now); len(connSamples) > 0 {
			f.Evidence = append(f.Evidence, model.Evidence{
				Signal:  "connections",
				Samples: connSamples,
			})
		}
	}
}

func (w *DegradationWatcher) clusterAllowed(cl string) bool {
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

func copyLabels(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		if strings.HasPrefix(k, "__") {
			continue
		}
		out[k] = v
	}
	return out
}

// podWorkloadName normalizes ephemeral Kubernetes pod suffixes (ReplicaSet/Pod random hashes
// and CronJob timestamps) so pod restarts or rollouts don't reset alert cooldowns.
func podWorkloadName(pod string) string {
	pod = strings.TrimSpace(pod)
	if pod == "" {
		return ""
	}
	parts := strings.Split(pod, "-")
	if len(parts) >= 2 && isK8sPodSuffix(parts[len(parts)-1]) {
		parts = parts[:len(parts)-1]
		if len(parts) >= 2 && isK8sControllerHash(parts[len(parts)-1]) {
			parts = parts[:len(parts)-1]
		}
		return strings.Join(parts, "-")
	}
	return pod
}

func isK8sPodSuffix(s string) bool {
	if len(s) != 5 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !strings.ContainsRune("bcdfghjklmnpqrstvwxz2456789", rune(s[i])) {
			return false
		}
	}
	return true
}

func isK8sControllerHash(s string) bool {
	if len(s) < 6 || len(s) > 10 {
		return false
	}
	allDigits := true
	hasDigit := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			hasDigit = true
			continue
		}
		allDigits = false
		if c < 'a' || c > 'z' {
			return false
		}
	}
	return allDigits || (len(s) >= 8 && hasDigit)
}
