[English](HOW_IT_WORKS.md) | [Русский](HOW_IT_WORKS.ru.md)

# How Deploy Watcher (Endministator) Works

Operational guide to execution modes, the scan pipeline, detectors, the GitOps release tracker, and notification delivery.

> See also:
> - [`INTEGRATIONS.md`](INTEGRATIONS.md) — connecting Grafana, telemetry backends, GitOps, Helm/OCI, OpenRouter, Telegram, and webhooks.
> - [`ARCHITECTURE.md`](ARCHITECTURE.md) — architecture diagram and detailed detection rules.
> - [`PROVIDERS_DESIGN.md`](PROVIDERS_DESIGN.md) — proposed provider/adapter layer and external driver registry (Proposed).

---

## 1. Execution Modes and CLI Commands

Entrypoint: `cmd/endministator/main.go`.

| Command | Mode | Description |
|---|---|---|
| `check` | one-shot | Runs all enabled detectors (`helm`, `degradation`, `connections`, `applications`) and prints a report (`text`/`markdown`/`json`). Dispatches notifications with `--notify`. |
| `helm` | one-shot | Runs only Helm/OCI freshness, Flux readiness, and GitOps drift checks. |
| `degradation` | one-shot | Runs only node, pod, stack (Caddy/Kafka/MySQL), and RED (gRPC/HTTP 5xx) degradation checks. |
| `connections` | one-shot | Runs only connection-error spike detection over metrics (`QueryRange`) and Loki logs. |
| `applications` | one-shot | Runs only explicitly configured application targets (opt-in, with telemetry timestamp contracts). |
| `releases` | one-shot | Executes a single step of the GitOps release tracker (`releases.Tracker.Step`): inspects new commits, advances `APPLYING`/`WATCHING` releases, and sends cards. |
| `watch` | daemon | Runs a continuous loop at `agent.interval` (or `--interval`) with cooldown deduplication and notification delivery. |
| `bot` | daemon | Runs the interactive Telegram bot (`/check`, `/helm`, `/degradation`, `/connections`, `/applications`, `/status`, `/releases`, `/ask`, `/help`) plus an optional background `watch` loop (`--watch` / `telegram.watch_on_bot: true`). |
| `version` | info | Prints the binary version. |

Each one-shot command (`check`, `helm`, `degradation`, `connections`, `applications`, `releases`) runs with a `2m` timeout and shuts down cleanly on `SIGINT`/`SIGTERM`.

### Exit Codes (One-shot Commands)

| Code | Meaning |
|---|---|
| `0` | Completed with no source errors and no findings at or above `--fail-on`. |
| `1` | `warning` finding present when `--fail-on warning`. |
| `2` | `critical` finding present (with `--fail-on critical` or `warning`), or config / CLI / initialization error. |
| `3` | Collection, analysis, delivery, or state-save error — **even with `--fail-on none`**. |

For `releases`: returns `0` when the step runs (individual query failures are reported via `errors=<N>` on stdout) and `2` on config or state errors.

---

## 2. Single Scan Pipeline (`Engine.RunOnce`)

```mermaid
flowchart LR
    A["BuildArsenal(cfg)"] --> B["Scanner.Scan(ctx, now)\n(parallel via yaitoo/async)"]
    B --> C["Correlate(findings)\n(RootCause + Impacted)"]
    C --> D["State.Observe\n(v2, atomic 0600)"]
    D --> E["Pending per destination\n(independent cooldown)"]
    E --> F["OpenRouter RCA\n(only pending scope)"]
    F --> G["Dispatch:\nWebhook / Telegram / Annotations"]
    G --> H["MarkDelivered on success\n& Save state"]
```

Key guarantees:

1. **Concurrent detection (`internal/detect`)**:
   - `Scanner` runs all enabled detectors in parallel via `github.com/yaitoo/async`.
   - `Detection` holds `Findings`, `Errors`, `Checks` (for `StatusReporter` implementations such as `applications`), and `Duration`.
   - `ScanResult.Completed()` lists only detectors with `len(Errors) == 0`.
2. **No false recovery**:
   - Source errors generate separate `observability` incidents.
   - Absent incidents are resolved **only** for the selected clusters and **only** after the corresponding detector completes without errors.
3. **Correlation (`internal/correlator`)**:
   - Findings sharing a `RootCauseKey` collapse into one `Incident`; findings with `AffectedByKey` attach under the root cause as `Impacted`.
   - Examples: an unavailable `HelmRepository` absorbs dependent `HelmChart`, `HelmRelease`, and waiting `Kustomization` findings; a Kafka error storm across ≥3 services collapses under `kafka:<host>` when `connections.kafka_broker_hosts` is configured.
4. **State v2 (`agent.state_file`)**:
   - Atomic `0600` file storing schema `version`, incident `records` (including `acked_revision`, `silenced_until`, and per-destination delivery acknowledgements), and `application_families` history.
   - One state file is intended for a **single process**. Multiple engines within one process (e.g. bot + background `watch`) serialize scans and saves.
   - Delivery is not `exactly-once`: a crash between sending and saving state can produce duplicates on the next cycle.
5. **Independent cooldowns**:
   - Webhook, each Telegram topic, and Grafana annotations track `last_notified_at` separately. One failing channel never blocks others or suppresses retries for itself.
   - `critical → warning → critical` creates a new revision and notifies immediately.

---

## 3. Delivery Modes (`DeliveryMode`)

Each detector and several sub-checks can be routed independently in `config.yaml`:

| Mode | Behavior |
|---|---|
| `realtime` | Findings are pushed immediately (subject to `hold_for`/`sustain_for`/`cooldown`). |
| `digest` | Findings are marked `DigestOnly = true` — suppressed from realtime push while remaining in reports, the deploy board, and the periodic `digest`. |
| `weekly` | Used only by `helm.upstream_mode`: sends a weekly digest of outdated charts every `helm.upstream_digest_interval` (default `168h`). The first run seeds the timestamp in `<state_file>.helm-weekly.json`. |
| `enrichment` | Used only by `connections.mode`: disables standalone connection alerts while keeping `EnrichServiceConnections` available during degradation and post-deploy checks. |
| `off` | Disables the check. |

`degradation` supports per-rule overrides:

```yaml
degradation:
  mode: "realtime"
  default_rule_mode: "digest"
  rule_modes:
    node_not_ready: "realtime"
    cpu_throttling: "off"
```

Precedence: `rule_modes[<stage>]` → `default_rule_mode` → `mode` → `realtime`.

---

## 4. Detectors

### 4.1. `helm` (`internal/detect/infra/helm.go`)
- Queries `gotk_resource_info` (`HelmRelease`, `HelmChart`, `HelmRepository`, `GitRepository`, `OCIRepository`, `Kustomization`) from Prometheus/VictoriaMetrics.
- **`ready=False` classification**: fetches recent Loki logs from `namespace="flux-system"`.
  - Rollouts (`InProgress`) or missing logs → `warning` held for `helm.not_ready_for` (default `10m`).
  - Explicit failures (`401/403`, `connection refused`, `not found`, `status: 'False'`) → immediate `critical`.
  - Continuous `ready=False` longer than `helm.escalate_after` (default `30m`) → escalated to `critical`.
  - `Unknown` readiness is held for `helm.unknown_for` (default `5m`).
  - `helm.severity_overrides` (first match by `cluster`/`namespaces`/`kinds`, supporting `!exclude`) runs last and can override even an escalated `critical`.
- **Upstream freshness (`helm.check_upstream`)**: reads HTTP `index.yaml` and OCI `/v2/<repo>/tags/list` (Bearer auth, capped at 5 pagination pages), applies `pinned_charts`, and groups releases sharing a chart.
- **Drift & blind spots**: checks `HelmChart.revision != HelmRelease.revision`, cross-cluster chart versions (`compare_clusters`), GitOps repo manifests (SemVer constraints and exact `image.tag` strings), `workqueue_depth`, and missing `gotk_resource_info` while `flux-system` is active.
- Maintenance findings (outdated charts, `pinned_charts`, GitOps drift) are excluded from push unless `notify.include_maintenance: true`.

### 4.2. `degradation` (`internal/detect/infra/degradation.go`)
- **Nodes**: `NotReady`, CPU, memory, disk (with `degradation.node_disk_ignore` exclusions), `conntrack`.
- **Pods & storage**: `OOMKilled`, `CrashLoopBackOff`/`ImagePullBackOff`/`CreateContainer*`, `Pending`/`Unknown`, missing Deployment replicas, CPU throttling, PVC usage. Transient states (`Pending`/`Unknown`, missing replicas, throttling) are held for `degradation.sustain_for` (default `5m`).
- **Stack & dependencies**: `max_over_time(up[<sustain_for>]) == 0` (single failed scrapes do not page), Caddy upstreams, Kafka (brokers, leaderless partitions, growing lag, `kafkax_consumer_partition_stalled`), MySQL (availability and replication).
- **RED**: gRPC error rate and p95 (absolute threshold or `> grpc_anomaly_multiplier` vs. 24h median above `grpc_min_rps`), HTTP 5xx. Degraded services are enriched with Tempo traces and Pyroscope top functions.

### 4.3. `connections` (`internal/detect/infra/connections.go`)
- Runs `QueryRange` (`baseline_window` vs. `current_window`) over kernel/network (`ListenDrops`, `TCPSynRetrans`, `conntrack`, container drops), gRPC (`UNAVAILABLE`/`DEADLINE_EXCEEDED`), Kafka, DB/SQL/MySQL pools, Caddy 502–504, VictoriaMetrics scrape errors, and SMTP dial errors.
- `internal/anomaly` applies Median + MAD Modified Z-score, ratio, min floor, and zero-to-burst detection.
- **Cost & safety guards**: `max_baseline_points` (default `60`), `query_backoff` (default `10m`) for failing signals, no HTTP retries on `5xx`.
- **Liveness gate**: `liveness_window` (default `2m`) drops spikes whose underlying counters have no fresh sample (preventing extrapolated `rate()` spikes from deleted pods).
- **Attribution & storms**: series without a `cluster` label are skipped; `namespace`/`pod`/`instance`/`host` are attached to findings. When ≥3 services hit Kafka/DB errors together, a storm root cause is synthesized (`kafka:<host>` if configured in `connections.kafka_broker_hosts`, otherwise `cluster-kafka-storm:<cluster>`).
- Also detects connection-error log bursts in Loki across `connections.loki_namespaces`.

### 4.4. `applications` (`internal/detect/applications`)
- Opt-in (`enabled: false`, `shadow: true` in built-in defaults).
- Queries Loki for case-insensitive `ERROR|FATAL|PANIC` by exact `(cluster, namespace, service_name)` with `max_entries + 1` to detect truncated windows.
- Normalizes events into stable error families (method, normalized route, status/class) without `trace_id`, pod, or query strings; raw messages are not stored and undergo best-effort redaction.
- Empty log results are reported as `healthy` **only** when every `telemetry[].query` returns a valid, fresh Unix timestamp (`<= max_age`); otherwise `unknown`.
- In `shadow: true`, findings appear in reports and `/applications` but are excluded from push notifications, Grafana annotations, and LLM calls (including `/ask`).

---

## 5. Release Tracker & `PostPushDiff` (`internal/releases`)

When `releases.enabled: true` (requires `helm.gitops_repo_url` or `helm.gitops_repo_path`), each `watch` / `bot --watch` cycle (or manual `releases` run) calls `Tracker.Step`:

```mermaid
stateDiagram-v2
    [*] --> Applying: new GitOps commit
    Applying --> Watching: gotk_resource_info confirms SHA
    Applying --> Reported: apply_timeout * 3 (apply_failed)
    Watching --> Watching: fast_check (at fast_check_at)
    Watching --> Reported: full_check (at full_check_at)
```

1. **Commit detection** (`gitdiff.go`):
   - Compares `HEAD` against `last_seen_sha` in `<state_file>.releases.json` (first run seeds `HEAD` without replaying history).
   - Parses changed YAML manifests (`HelmRelease`, `Deployment`, `StatefulSet`, `DaemonSet`, skipping `kustomization.yaml`, `*.sops.yaml`, and `*.enc.yaml`).
   - Infers cluster from path segments or `Flux-Env` git trailer; manifests under `apps/` omitting `metadata.namespace` fall back to `releases.default_apps_namespace` (default `"default"`).
   - Records `image.tag`, `chart.version`, and whether `spec.values` changed.
2. **Apply tracking** (`APPLYING`):
   - Verifies `gotk_resource_info{cluster=...}` and commit ancestry via `git merge-base --is-ancestor`.
   - After `releases.apply_timeout`, sends a failure/timeout card enriched with Loki errors from `namespace="flux-system"`; closes as `apply_failed` at `3 * apply_timeout`.
3. **Post-deploy diff** (`WATCHING`, `diff.go`):
   - Compares baseline window `[AppliedAt - baseline_start, AppliedAt - baseline_end]` against post window (`[AppliedAt, now]` for fast check; `[AppliedAt + post_start, AppliedAt + full_check_at]` for full check).
   - Checks restarts, `OOMKilled`, waiting reasons (`CrashLoopBackOff`/`ImagePullBackOff`/`ErrImagePull`), unavailable replicas, new/spiking Loki error families (`log_spike_ratio`, `log_spike_min_count`), gRPC error rate and p95, memory growth (`memory_growth_warn_pct`, `memory_growth_min_mb`), plus Tempo traces, Pyroscope hot functions, and connection enrichment on problems.
   - `fast_check` sends a card only when problems are detected; `full_check` sends on problems or when `releases.notify_on_ok: true`.

---

## 6. Deploy Board, Digests, Buttons, and AI Analysis

- **Pinned deploy board (`internal/board`)**: when `deployments.enabled: true`, edits a single pinned Telegram message every `deployments.interval` (default `2m`); `message_id` persists in `deployments.state_file`. Includes only `helm`/`deployment`/`pod`/`container` findings (including `maintenance`); PVC, node, Kafka, and MySQL findings stay out. Re-pins if unpinned, recreates if deleted.
- **Periodic digest (`internal/digest`)**: when `digest.enabled: true`, sends one rich message per cluster in `digest.clusters` every `digest.interval` (default `1h`) containing that cluster's incidents/checks, Loki `level=error` aggregate over `digest.lookback`, optional log samples (`digest.include_log_samples`), and AI summary. First digest fires one interval after startup.
- **Telegram inline buttons**: push alerts attach `✅ Ack` (mutes reminders for the current revision until escalation or a new lifecycle) and `🔕 1h / 4h / 24h` (silences until expiry regardless of escalation). Callbacks are accepted only from allowed chats.
- **OpenRouter AI analysis (`internal/clients/openrouter.go`)**: requires **explicit opt-in** (`openrouter.enabled: true` or `--openrouter-api-key`). Analyzes only the `warning`/`critical` incidents pending for a given destination/topic. `Evidence.Samples` are excluded by default (`include_evidence_samples: false`); exported text goes through best-effort regex redaction.
