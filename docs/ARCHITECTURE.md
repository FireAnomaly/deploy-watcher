[English](ARCHITECTURE.md) | [Русский](ARCHITECTURE.ru.md)

# Endministator — Autonomous Grafana Monitoring Agent Architecture

> See also: [`HOW_IT_WORKS.md`](HOW_IT_WORKS.md) (runtime walkthrough), [`INTEGRATIONS.md`](INTEGRATIONS.md) (external dependency setup), [`PROVIDERS_DESIGN.md`](PROVIDERS_DESIGN.md) (proposed adapter layer and driver registry).

## 1. Goal and Scope

**Endministator** is an autonomous observability agent (control-loop service + CLI) that continuously inspects the observability stack behind Grafana to surface degradations, infrastructure drift, anomalies, and error bursts before or alongside alert escalations, enriching findings with supporting evidence (RCA — Root Cause Analysis).

### Data Source Arsenal

| Signal | System | Role in the Agent | Access |
|---|---|---|---|
| **Metrics** | VictoriaMetrics / Prometheus (`uid: prometheus`) | Instant/Range PromQL & MetricsQL: baseline vs. current, MAD z-score, Flux/K8s/Node/RED/Pool/TCP | Grafana Proxy or direct HTTP `:8428` |
| **Logs** | Loki (`uid: loki`) | Flux errors, connection spikes, stable application error families with safe diagnostics | Grafana Proxy or direct HTTP `:3100` |
| **Traces** | Tempo (`uid: tempo`) | Error and slow span search to pinpoint downstream latency/error sources | Grafana Proxy or direct HTTP `:3200` |
| **Profiles** | Pyroscope (`uid: pyroscope`) | Profile comparisons (`process_cpu`, `wall`, `goroutines`, `mutex:delay`, `inuse_space`) | Grafana Proxy or direct HTTP `:4040` |
| **Control Plane** | Grafana API | Datasource health checks, firing/pending/error alerts, annotation publishing | HTTP API (`Bearer glsa_...`) |
| **Helm / GitOps** | Helm `index.yaml`, OCI `/v2/` API, local/managed GitOps repo | Upstream chart freshness and Git manifest drift vs. live `gotk_resource_info`; managed clone syncs before each scan | HTTPS / OCI Registry / FS / Git over SSH |

---

## 2. Architecture Diagram

```mermaid
flowchart TB
    subgraph Arsenal["Observability & GitOps Arsenal"]
        GF["Grafana API\n(Health, Alerts, Proxy, Annotations)"]
        VM["VictoriaMetrics / Prometheus\n(PromQL / MetricsQL)"]
        LK["Loki\n(LogQL)"]
        TM["Tempo\n(TraceQL & Traces)"]
        PY["Pyroscope\n(CPU / Wall / Goroutines / Alloc)"]
        HR["Helm Repos & OCI Registries\n(index.yaml, /v2/tags/list)"]
        GIT["GitOps Repo\n(clusters, services, apps)"]
    end

    subgraph Agent["Endministator Core"]
        SCH["Scheduler / CLI\n(watch loop | one-shot check)"]
        subgraph Watchers["Alert Detectors (internal/detect)"]
            WH["Helm & Flux Watcher\n- Upstream freshness\n- Flux Ready/Suspended\n- Git vs Cluster drift\n- KSM blind-spot check"]
            WD["Degradation Watcher\n- Node/Pod saturation\n- CPU throttling & OOM\n- Stack / Kafka / MySQL\n- RED latency/err anomalies"]
            WC["Connection Spike Watcher\n- Median+MAD burst detection\n- TCP/Conntrack/Netstat\n- gRPC/Kafka/DB pool/Proxy\n- Loki connect-error bursts"]
            WA["Application Error Pilot\n- Explicit service scopes\n- Stable error families\n- Timestamp telemetry contracts\n- Healthy / Firing / Unknown"]
        end
        subgraph RCA["Phase 2: Cross-Signal RCA & Alert Triage"]
            INV["Investigator\n- Tempo error/slow spans\n- Pyroscope diff hot frames\n- Grafana alert audit"]
        end
        COR["Incident Correlator\n(Root-Cause Grouping + Dedup/Cooldown)"]
        SUM["Report & Optional LLM Triage\n(Deterministic Markdown/JSON + OpenRouter)"]
        NOT["Notifier\n(Stdout, Webhook, tgproxy/Telegram, Grafana Annotations)"]
    end

    GF -->|"Proxy / API"| VM & LK & TM & PY
    VM & LK & HR & GIT --> WH
    VM & LK & TM & PY --> WD
    VM & LK & TM --> WC
    VM & LK --> WA
    WD & WC -->|"Enrich high-severity"| INV
    TM & PY & GF --> INV
    WH & WD & WC & WA & INV --> COR
    COR --> SUM --> NOT
```

---

## 3. Data Model and Runtime Loop

### 3.1. Unified Scan Cycle (`RunOnce`)

```mermaid
sequenceDiagram
    participant E as Engine
    participant W as Watchers (Parallel)
    participant A as Arsenal (VM/Loki/Tempo/Helm)
    participant C as Correlator
    participant S as State Store (Cooldown)
    participant N as Notifier

    E->>W: Run(ctx, snapshotWindow)
    par Helm & Flux
        W->>A: Query gotk_resource_info + up + Helm index.yaml + OCI tags + Loki flux-system
    and Degradation
        W->>A: Query Node/Pod/Stack/Kafka/MySQL + 24h RED baseline + Tempo/Pyroscope hints
    and Connection Spikes
        W->>A: QueryRange(capped steps) TCP/Conntrack/gRPC/Kafka/DB/Caddy + Loki connect bursts
    and Application Pilot
        W->>A: Scoped Loki ERROR/FATAL/PANIC + independent telemetry timestamps
    end
    W-->>E: []Finding (evidence, metric/log samples, Grafana Explore URLs)
    E->>C: Correlate(findings)
    Note over C: Collapse downstream symptoms:<br/>e.g. HelmRepo timeout -> HelmRelease NotReady<br/>or Kafka down -> connect errors
    C-->>E: []Incident
    E->>S: Observe(incidents, successful watcher scopes)
    E->>S: Pending(destination, cooldown)
    E->>N: Dispatch pending incidents per destination
    N-->>E: Delivery result
    E->>S: MarkDelivered only on success
    E->>S: Save observations and acknowledgements
```

Detection state is separate from delivery acknowledgements. Webhook, each Telegram topic, and Grafana annotations each maintain their own cooldown; one destination failing does not suppress its own retries or duplicate delivery to healthy destinations.
A `critical → warning → critical` transition creates a new revision for delivery. After a confirmed recovery, a recurrence starts a new lifecycle.
Absent incidents resolve only within selected clusters and only after a successful scan by the owning watcher: a data-source error never proves recovery.
Watcher errors emit separate `observability` incidents. One-shot commands exit with `3` on errors regardless of the severity filter; annotation delivery errors are included in the report.
Acknowledgements are written after delivery, so a crash between sending and saving may duplicate a message; exactly-once delivery is not guaranteed. One state file is intended for a single process.
When the application watcher is enabled, Observe/Save run even without `--notify` so one-shot commands do not lose family history. Multiple bot engines in the same process serialize those scans and reload state; this is not cross-process locking.

### 3.2. Detection Boundary (`internal/detect`)

Detection is decoupled from reaction. `internal/detect` owns the `Detector` interface, client arsenal, and `Scanner`: detectors (`detect/infra`, `detect/applications`) execute concurrently via `github.com/yaitoo/async`, and `Scanner.Notify` reports settled detections as each detector finishes. `ScanResult` aggregates findings, errors, check statuses, and error-free detectors. Correlation, cooldown, state, LLM triage, and delivery (webhook, Telegram, Grafana annotations) stay in `internal/engine`: detectors never send notifications. A detector returning an error is not considered complete — absence of findings does not prove recovery.

### 3.3. Low-noise Detection Principles

1. **Statistical baseline control in `connections`**:
   Production always carries background noise (e.g. steady `0.2 pkt/s` Calico drops or baseline TCP retransmits). `internal/anomaly` uses robust statistics:
   - Baseline window (default `[now-1h : now-10m]`) vs. current window (`[now-10m : now]`). Steps per signal are capped by `connections.max_baseline_points` (60): wider windows automatically use coarser steps to protect VictoriaMetrics from expensive range scans over `container_*` and node series. Failing signals back off for `connections.query_backoff` (10m) while staying visible as errors. The HTTP client does not retry `5xx` responses: `504` often means the backend is still executing an expensive query, and immediate retries double the load.
   - Scoring uses **Median** and **MAD** (Median Absolute Deviation): $\text{Modified Z} = \frac{x_{\text{cur}} - \text{median}}{1.4826 \cdot \text{MAD}}$.
   - Combines **minimum noise floor (`MinFloor`)** + **burst ratio (`Ratio = current / baseline`)** + **Zero-to-Burst** handling (when the median is 0 and the current window crosses the floor).
2. **Degradation against each service's 24h baseline**:
   For low-latency services (e.g. normal p95 = 20ms jumping to 600ms), current p95 is compared to `quantile_over_time(0.5, ...[1d:10m])`, gated by minimum RPS (`> 0.05–0.1 req/s`).
3. **Root-cause enrichment at detection time**:
   - When `HelmRepository` or `HelmRelease` has `ready!="True"`, the latest error is pulled from Loki `{cluster=..., namespace="flux-system", level="error"}` rather than emitting a bare "not Ready".
   - When `gotk_resource_info` is missing in a cluster that has `kube_deployment_created{namespace="flux-system"}`, a monitoring blind spot is reported (`kube-state-metrics` down or outdated GVKs in `customResourceState`).
4. **Cross-signal correlation (`internal/correlator`)**:
   Separate findings sharing a root cause (e.g. `app-charts` outage → `HelmChart`/`HelmRelease` failures; Kafka broker down → `messaging_kafka_connect_errors_count_total`) collapse into one `Incident` with `RootCause` and `Impacted`.

### 3.4. Application Observation Contract and Shadow Mode

`applications` is opt-in; examples configure `production/apps/api-gateway` and `notifier`, `10m` window, `7d` history retention, and `shadow: true`. Each target defines its own `min_count`, `for`, independent timestamp telemetry queries, and exact normalized-type exclusions with reasons.

New error types emit `warning`; known types below the sustained threshold emit `info`. Event counts live in `Evidence`, while incident `Occurrences` still count scans. Sustained threshold breaches respect `for`; unknown/skipped scans reset the hold timer without claiming recovery.

Loki queries match exact `cluster`/`namespace`/`service_name` and case-insensitive `ERROR`/`FATAL`/`PANIC`. Requesting `max_entries + 1` detects incomplete windows: truncated targets return `unknown` and a `WatcherError` without partial families or advancing history. Malformed Loki streams/timestamps or instant vector samples never degrade into empty success results.

Independent PromQL/MetricsQL checks return the Unix timestamp of the last observation. Missing, NaN/Inf, future, or stale values produce `unknown`. In MetricsQL, `timestamp()` is taken before filtering (`timestamp(series) and (series > 0)`) so implicit subqueries do not distort series time. Example queries attest sampled instrumentation/replicas, not business success or log completeness.

Fingerprints exclude volatile IDs, query strings, pods, and `trace_id`. Diagnostics are reconstructed from bounded semantic fields; arbitrary messages become opaque hashes. Raw JSON bodies and query strings are neither stored nor exported. Regex redaction remains best effort: PII disguised as a static route or class name cannot be universally identified.

State v2 stores `records` with per-destination delivery acknowledgements and `application_families` with hash/scope/timing. Legacy maps migrate on save while preserving acknowledgements. Writes are atomic (`0600`); unknown versions or corruption halt execution rather than resetting history.

Shadow targets are excluded from webhooks, Telegram push, Grafana annotations, and LLM calls (including `/ask`), while staying visible in interactive reports. A failed delivery of a new type keeps it `warning` for retry even once known to the detector; baseline entries observed during shadow are not broadcast when shadow is turned off. Push should only be enabled after separate pilot sign-off; existing Grafana alert rules stay enabled during shadow.

### 3.5. Core Alerting Policy

The goal is not silence, but separating new failures from known state and routine maintenance.

- **Cooldown is a reminder, not a new outage.** Delivered active incidents remind no more often than `agent.cooldown` (default `1h`). Severity escalations, new incidents, and failed deliveries are never suppressed.
- **Grouping is display-only.** Homogeneous `Kustomization`/`HelmRelease` bursts in one cluster render in a single block listing every object. Each incident keeps its own fingerprint, delivery tracking, and retry. Shared `lastApplied` does not prove a bad commit; messages state explicitly when root cause is unknown. `HelmRepository` and other source kinds group separately.
- **Pinned deploy board.** A single Telegram message is edited in place (`deployments.interval`, `2m`) and pinned via `pinChatMessage`; `message_id` persists in a separate state file. Before editing, `getChat.pinned_message` is checked: unpinned boards are re-pinned, deleted ones are recreated. Only helm/deployment/pod/container findings appear (tagged `maintenance`); PVCs, nodes, Kafka, and MySQL remain in digests only.
- **Maintenance is separate from incidents.** Outdated charts, `pinned_charts` mismatches, and GitOps drift carry `Maintenance` and stay report-only unless `notify.include_maintenance: true`. Unready Flux objects, missing replicas, and disk issues remain alertable.
- **Transient holds.** `Pending`, missing replicas, CPU throttling, and Flux `Unknown` carry `HoldFor` from `degradation.sustain_for` / `helm.unknown_for`. Flux `ready=False` is classified via Loki logs: rollouts (`InProgress`) or missing logs hold as `warning` for `helm.not_ready_for`, explicit failures (`status: 'False'`, auth, connection, not found) fire immediately as `critical`, and continuous `False` longer than `helm.escalate_after` escalates to `critical` (in-memory `falseSince`, reset on restart). Holds accumulate only across complete scans; incomplete scans pause them without resolving incidents. Confirmed `critical` findings never wait.
- **LLM sees exactly what is being sent.** Analysis runs over pending incidents scoped to a specific recipient/topic and is reused when scopes match. System prompts enforce separating facts from hypotheses. Interactive `/check` keeps the full snapshot.
- **No false recovery.** Changing values, pods, or revisions is not treated as a new outage; missing symptoms close an incident only after a complete scan by the owning watcher in that cluster.

---

## 4. Detailed Specification: Infrastructure Monitoring (Phase 1)

### 4.1. Helm Chart Freshness and GitOps (`internal/detect/infra/helm.go`)

1. **Upstream Freshness (HelmRepo & OCI Registry)**:
   - Parses `gotk_resource_info` for `HelmRepository` (`url`) and `HelmRelease` (`chart_name`, `chart_source_name`, `chart_source_namespace`, `revision`, `exported_namespace`, `name`).
   - Discovered repositories and correlation keys are scoped by `cluster/namespace/name`; clusters are filtered before discovery. GitOps `sourceRef.namespace` fills missing labels; ambiguous sources fail with an error. Explicit `helm.repositories` act as global name-based overrides.
   - Supports `pinned_charts` policy (e.g. pinning `kube-state-metrics` to a cluster-compatible version).
   - Fetches `index.yaml` from HTTP/HTTPS Helm repos and tags from OCI registries (`GET /v2/<repo>/tags/list` with Bearer `WWW-Authenticate` support), comparing with SemVer 2.0 (ignoring prereleases, splitting `major`/`minor`/`patch`).
   - OCI pagination is capped at 5 pages; a trailing link produces an incomplete-catalog error.
   - Checks **chart version divergence** across services and environments (`dev` vs. `production`).
2. **Flux GitOps Health & Sync Drift**:
   - Checks `ready != "True"` and `suspended == "true"` for `HelmRelease`, `HelmChart`, `HelmRepository`, `GitRepository`, `OCIRepository`, and `Kustomization`.
   - Classifies `ready=False` from `flux-system` Loki logs: transient (`InProgress`) → `warning` + `helm.not_ready_for`; explicit failure → `critical`; no logs → `warning` + hold; continuous `False` > `helm.escalate_after` → `critical`.
   - `Kustomization` waiting on unready Flux sources (`timeout waiting for: [Kind/ns/name status: '...']`) receives the source's `AffectedByKey` and collapses under its incident.
   - `helm.severity_overrides` (cluster + namespaces with `!` excludes + kinds → severity/hold_for) reclassifies unready objects; first match wins, applied last, and may downgrade an escalated `critical`.
   - Checks revision drift: `HelmChart.revision != HelmRelease.revision`.
   - Optional GitOps repo diff: `gitops_repo_path` is a manual checkout; `gitops_repo_url` is a managed clone in `gitops_repo_dir` updated via `fetch` + `reset --hard` before each scan. Sync errors become watcher errors rather than "no drift". Installed versions are matched against SemVer constraints (`4.0.x`, `~1.2`, `>=1.0 <2.0`); `image.tag` uses exact string comparison.
   - Checks `workqueue_depth`, `controller_runtime_reconcile_errors_total`, and missing metrics (`kube_state_metrics` down / `gotk_resource_info` absent).

### 4.2. Infrastructure & Service Degradation (`internal/detect/infra/degradation.go`)

1. **Nodes & Kubernetes**: `NotReady`, CPU > 85%, Mem available < 10%, Disk used > 85%, Conntrack > 80%, Pod `OOMKilled`, `CrashLoopBackOff`/`ImagePullBackOff`, `Pending`/`Unknown`, missing Deployment replicas, Container CPU throttling > 25%, PVC > 85%.
   - `degradation.node_disk_ignore` configures `(instance, mountpoint_regex)` exclusions for `node_disk_high`.
   - `connections.kafka_broker_hosts` maps `cluster -> host` to collapse Kafka storms into `kafka:<host>`.
   - `releases.default_apps_namespace` sets the default namespace for manifests under `apps/` omitting `metadata.namespace`.
   - `openrouter.http_referer` configures the `HTTP-Referer` header for OpenRouter.
2. **Observability Stack & DB/Brokers**: sustained `up == 0` (`max_over_time(up[degradation.sustain_for]) == 0`, default `5m`), unhealthy Caddy upstreams (`caddy_reverse_proxy_upstreams_healthy == 0`), `vm_promscrape_scrapes_failed_total`, Kafka `kafka_brokers < 1`, leaderless partitions, growing `kafka_consumergroup_lag`, MySQL replication != 1, high `max_used_connections / max_connections`.
3. **Service Degradation (RED)**: gRPC `rpc_server_call_duration_seconds` error rate > 5%, p95 > 2s or > 3x the 24h median, HTTP/Caddy 5xx spike. Degraded services invoke Tempo (error/slow traces) and Pyroscope (CPU/goroutine hotspots) enrichment.

### 4.3. Connection Error Spikes (`internal/detect/infra/connections.go`)

Multi-signal `QueryRange` detection (default 1h baseline vs. 10m window, Median + MAD + BurstRatio + MinFloor; step scaled to `max_baseline_points`) plus Loki log bursts:

Triggered spikes must pass a liveness gate: underlying `rate()` counters must have a sample within `connections.liveness_window` (default `2m`) or the finding is dropped. Otherwise `rate()` extrapolates the final samples of deleted pods until staleness expires. When baseline median is zero, degenerate MAD z-score and ratio values are omitted from summaries.

1. **Kernel / Network / K8s**: `node_netstat_TcpExt_ListenDrops`, `ListenOverflows`, `TCPSynRetrans`, `TCPTimeouts`, `Tcp_OutRsts`, `Tcp_InErrs`, `TcpExt_TCPRcvQDrop`, `node_nf_conntrack_stat_drop`, `insert_failed`, `container_network_{receive,transmit}_{errors,packets_dropped}_total`.
2. **gRPC / RPC**: `rpc_client_call_duration_seconds_count{rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}` and matching `rpc_server_*`.
3. **Kafka**: `messaging_kafka_connect_errors_count_total` (warning); `messaging_kafka_read_errors_count_total` / `write_errors_count_total` (informational only); `mailing_kafka_publish_errors_total`.
4. **DB & Connection Pools**: `db_pool_wait_count_total`, `db_sql_connection_wait_total`, `db_client_connections_timeouts`, `go_sql_wait_count_total`, `mysql_global_status_connection_errors_total`, `mysql_global_status_aborted_connects`.
   - Wait-counter aliases prefer `db_sql_connection_wait_total` → `go_sql_wait_count_total` → `go_sql_connections_wait_count_total` for identical non-name labelsets while keeping distinct pools and timeouts additive.
   - Additive counters are unioned after independent `rate()` calls with restored source names, avoiding range subqueries.
5. **Kafka Consumer Impact**: `kafkax_consumer_partition_stalled > 0` (partition stuck after retries) is `critical`; growing `kafka_consumergroup_lag` is a broker-side impact signal. Client read/write errors remain informational.
6. **Proxy / Ingress / Scrape / SMTP**: `caddy_http_request_errors_total`, `caddy_http_request_duration_seconds_count{code=~"502|503|504"}`, `vm_promscrape_dial_errors_total`, `vm_http_conn_timeout_closed_conns_total`, `mailing_smtp_dial_errors_total`.
7. **Loki Log Burst**: `sum by (cluster, namespace, service_name) (count_over_time(... |~ "connection refused|connection reset|broken pipe|unexpected EOF|i/o timeout|Client.Timeout|context deadline exceeded|dial tcp|no such host|too many connections|pool exhausted|TLS handshake" [5m]))` compared to the prior hour's average with sample log lines.

---

### 4.4. Bot Access Control and LLM Context Export

Bot commands are permitted only via `allowed_chat_ids`, a numeric `chat_id`, or explicit `allow_all_chats`. Without a policy, startup fails before contacting Telegram. Four workers serve a bounded queue of 16 commands; overflow is rejected and cancellation discards queued work.

OpenRouter runs only with `openrouter.enabled: true` or explicit `--openrouter-api-key`; `OPENROUTER_API_KEY` alone does not override `enabled: false`.
By default `include_evidence_samples: false`: samples and their known copies in text fields are stripped before context truncation. When explicitly enabled, samples and remaining exported text pass through best-effort credential/PII redaction. This is not guaranteed full anonymization: sensitive environments should use an approved provider or internal endpoint.

The periodic `digest` runs per cluster in `digest.clusters`, combining that cluster's incidents/checks with Loki `level=error` aggregates for the same label. Opt-in `digest.include_log_samples` sends sampled error lines to OpenRouter (still best-effort redaction). The first digest waits one `digest.interval` after startup so frequent restarts do not multiply heavy Loki aggregations.

## 5. Roadmap (Phase 2 & Phase 3)

- **Phase 2 (Deep investigation & Grafana audit)**:
  - `internal/investigators/traces`: automatic Tempo critical-path analysis to distinguish upstream vs. downstream DB/gRPC/Kafka bottlenecks.
  - `internal/investigators/pyroscope`: automatic flamegraph diffing (`process_cpu`, `goroutines`, `mutex:delay`, `inuse_space`) between pre-incident and degraded windows.
  - `internal/detect/alerts`: Grafana Alerting rule audit (stuck `nodata`/`error` rules, broken expressions, duplicates).
- **Phase 3 (LLM triage & closed loop)**:
  - OpenRouter/LLM postmortem hypotheses grounded strictly in `Evidence`.
  - Grafana dashboard annotations on spikes/degradations and interactive Telegram (`tgproxy`) reporting.
