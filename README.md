[English](README.md) | [Русский](README.ru.md)

# deploy-watcher (`endministator`)

Autonomous monitoring agent (CLI + daemon + Telegram bot) built in Go for Kubernetes, Flux GitOps, and Grafana observability stacks (VictoriaMetrics/Prometheus, Loki, Tempo, Pyroscope). Designed for SRE, platform, and backend engineers who need correlated failure detection, GitOps drift and post-deploy regression checks, and alert routing with explicit unknowns instead of silent false-OK states.

> **Naming note:** the Go module and repository are named `deploy-watcher`, while the CLI binary, entrypoint directory (`cmd/endministator`), and default state filename (`.endministator-state.json`) currently use `endministator`.

---

## Documentation

| Document | Contents |
|---|---|
| [`docs/HOW_IT_WORKS.md`](docs/HOW_IT_WORKS.md) | Execution modes, `Engine.RunOnce` pipeline, detectors, release tracker, board, and digests |
| [`docs/INTEGRATIONS.md`](docs/INTEGRATIONS.md) | Connection guides for Grafana, telemetry backends, GitOps, Helm/OCI, OpenRouter, Telegram, `tgproxy`, and webhooks |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | Architecture diagram, data model, and detection rules |
| [`docs/PROVIDERS_DESIGN.md`](docs/PROVIDERS_DESIGN.md) | Proposed provider/adapter layer and external driver registry design (not yet implemented) |

---

## Key Features

Confirmed in the current codebase and [`config.example.yaml`](config.example.yaml):

- **Helm & Flux GitOps monitoring** (`internal/detect/infra/helm.go`):
  - Monitors `gotk_resource_info` for `HelmRelease`, `HelmChart`, `HelmRepository`, `GitRepository`, `OCIRepository`, and `Kustomization`.
  - Enriches `ready=False` objects with Loki logs from `namespace="flux-system"`: transient rollouts (`InProgress`) or missing logs are held as warnings for `helm.not_ready_for`, explicit errors fail as `critical` immediately, continuous failures escalate after `helm.escalate_after`, and `Unknown` waits for `helm.unknown_for`.
  - Supports `helm.severity_overrides` (first match by `cluster`, `namespaces` with `!exclude`, and `kinds`), `workqueue_depth` and blind-spot checks, cross-cluster chart comparison (`compare_clusters`), and `pinned_charts`.
  - Checks upstream chart freshness via Helm `index.yaml` and OCI `/v2/<repo>/tags/list` (Bearer auth, capped at 5 pagination pages).
  - Detects GitOps drift against either a read-only checkout (`helm.gitops_repo_path`) or an agent-managed clone (`helm.gitops_repo_url`, synced with `fetch --prune` + `reset --hard` or `pull --ff-only` before each scan).
- **Infrastructure & service degradation** (`internal/detect/infra/degradation.go`):
  - Nodes (`NotReady`, CPU, memory, disk with configurable `degradation.node_disk_ignore`, conntrack), pods/workloads (`OOMKilled`, `CrashLoopBackOff`/`ImagePullBackOff`/`CreateContainer*`, `Pending`/`Unknown`, missing Deployment replicas, CPU throttling, PVC usage).
  - Scrape targets (`max_over_time(up[<sustain_for>]) == 0`), Caddy upstreams, Kafka (brokers, leaderless partitions, growing consumer lag, `kafkax_consumer_partition_stalled`), and MySQL (availability and replication).
  - RED checks for gRPC error rate / p95 (absolute threshold or ratio over 24h median) and HTTP 5xx, with optional Tempo trace and Pyroscope profile enrichment.
  - Per-rule delivery routing via `degradation.default_rule_mode` and `degradation.rule_modes` (`realtime` | `digest` | `off`).
- **Connection error spike detection** (`internal/detect/infra/connections.go`, `internal/anomaly`):
  - Median + MAD Modified Z-score, burst ratio, min floor, and zero-to-burst detection over `QueryRange` for TCP/netstat/conntrack/container drops, gRPC `UNAVAILABLE`/`DEADLINE_EXCEEDED`, Kafka, DB/SQL/MySQL pools, Caddy 502–504, VictoriaMetrics scrape errors, and SMTP dial errors.
  - Query cost and correctness guards: `max_baseline_points`, `query_backoff`, no HTTP retry on `5xx`, and `liveness_window` to ignore extrapolated `rate()` from dead series.
  - Drops series without a `cluster` label, attaches workload identity labels, correlates ≥3-service Kafka storms into `kafka:<host>` via `connections.kafka_broker_hosts`, detects Loki connection-error bursts across `connections.loki_namespaces`, and supports `enrichment` mode.
- **Opt-in application error monitoring** (`internal/detect/applications`):
  - Explicit `(cluster, namespace, service)` scopes with case-insensitive `ERROR|FATAL|PANIC` Loki queries (`max_entries + 1` truncation check).
  - Groups errors into stable families (method, normalized route, status/class) with best-effort redaction; excludes raw payloads and variable IDs.
  - Requires independent Unix-timestamp telemetry checks (`telemetry[].query`) to report `healthy`; missing/stale/invalid timestamps yield `unknown`.
  - Runs in `shadow: true` by default (visible in reports and `/applications`, excluded from push notifications, Grafana annotations, and LLM calls).
- **GitOps release tracker & PostPushDiff** (`internal/releases`):
  - Watches new commits in the GitOps repository (`apps/`, `infrastructure/`, `clusters/`), uses `releases.default_apps_namespace` when `metadata.namespace` is omitted under `apps/`, and reads optional `Flux-Env`, `Triggered-By`, and `Source` git trailers.
  - Tracks Flux rollout status via `gotk_resource_info` and `git merge-base --is-ancestor`, sending failure/timeout alerts after `releases.apply_timeout`.
  - Compares baseline vs. post-deploy windows at `fast_check_at` and `full_check_at` (pod restarts/OOM/waiting reasons, Loki error families, gRPC error rate/p95, memory growth, Tempo traces, Pyroscope hotspots, and connection enrichment).
- **Correlation, state v2 & delivery** (`internal/correlator`, `internal/engine`, `internal/notify`, `internal/board`, `internal/digest`, `internal/bot`):
  - Root-cause grouping (`RootCauseKey` / `AffectedByKey`), incomplete-scan safety (errors become `observability` incidents and never mark absent incidents recovered), atomic `0600` state file (`version`, `records`, `application_families`), and independent per-destination cooldown.
  - Outputs to stdout (`text`/`markdown`/`json`), Grafana annotations, generic webhooks, Telegram Bot API (topic routing via `thread_ids`, `sendRichMessage` with chunked HTML fallback, interactive bot commands, `ack`/`1h`/`4h`/`24h` inline buttons, pinned deploy board, hourly per-cluster digest, weekly Helm/OCI digest), and `tgproxy` relay.
  - Bot access control fails closed unless `allowed_chat_ids`, a numeric `chat_id`, or `allow_all_chats: true` is set.
- **Opt-in OpenRouter AI analysis** (`internal/clients/openrouter.go`):
  - Requires explicit `openrouter.enabled: true` or `--openrouter-api-key` (setting `OPENROUTER_API_KEY` alone does not enable it).
  - Supports custom `base_url`, `model`, and `http_referer`.
  - Analyzes only the pending incident scope per destination; raw evidence/log samples require explicit opt-in (`openrouter.include_evidence_samples` / `digest.include_log_samples`) and go through best-effort regex redaction.

---

## Quick Start

### Dependencies

- Go `1.26.10` (from [`go.mod`](go.mod)).
- `git` (required when `helm.gitops_repo_url` or `releases.enabled: true` is used).
- `ssh` (required when cloning a GitOps repository over SSH).
- Reachable Grafana URL (`grafana.url`) or direct VictoriaMetrics/Prometheus URL (`direct.victoriametrics_url`).

### Install & Run

```bash
git clone https://github.com/FireAnomaly/deploy-watcher.git
cd deploy-watcher
cp config.example.yaml config.yaml
export GRAFANA_TOKEN="glsa_..."

# Build binary
go build -o endministator ./cmd/endministator

# One-shot check across enabled detectors
./endministator check --config config.yaml --format text
```

Or run without building:

```bash
go run ./cmd/endministator check --config config.yaml --format text
```

There is no `Makefile`, `Taskfile`, `Dockerfile`, or CI config in this repository (`[TODO]`).

---

## Configuration

Copy [`config.example.yaml`](config.example.yaml) to `config.yaml`. YAML values support `${VAR}` and `${VAR:-default}` expansion when loaded via `config.Load`.

Precedence order: **CLI flags → environment variables → YAML file → built-in defaults**. Secret fields from env vars only fill in when the corresponding YAML field is empty.

### Environment Variables

| Variable | Config field | Notes |
|---|---|---|
| `GRAFANA_URL` | `grafana.url` | Overrides YAML value when non-empty |
| `GRAFANA_TOKEN` | `grafana.token` | Applied only if YAML value is empty |
| `VICTORIAMETRICS_URL` | `direct.victoriametrics_url` | Bypasses Grafana proxy for metrics |
| `LOKI_URL` | `direct.loki_url` | Bypasses Grafana proxy for logs |
| `TEMPO_URL` | `direct.tempo_url` | Bypasses Grafana proxy for traces |
| `PYROSCOPE_URL` | `direct.pyroscope_url` | Bypasses Grafana proxy for profiles |
| `OPENROUTER_API_KEY` | `openrouter.api_key` | Does **not** enable OpenRouter on its own |
| `OPENROUTER_BASE_URL` | `openrouter.base_url` | Custom OpenRouter-compatible endpoint |
| `OPENROUTER_MODEL` | `openrouter.model` | Model ID |
| `TELEGRAM_BOT_TOKEN` | `telegram.bot_token` | Applied only if YAML value is empty |
| `TELEGRAM_API_URL` | `telegram.api_url` | Custom Bot API base URL |
| `TELEGRAM_CHAT_ID` | `telegram.chat_id` | Applied only if YAML value is empty |
| `TELEGRAM_THREAD_ID` | `telegram.thread_id` | Applied only if YAML value is empty |
| `TGPROXY_URL` | `telegram.tgproxy_url` | Optional HTTP alert relay endpoint |
| `GIT_SSH_COMMAND` | — | Used by `internal/clients/gitops.go`; defaults to `ssh -o BatchMode=yes` |
| `OCI_REGISTRY_USER` / `OCI_REGISTRY_PASSWORD` | `helm.repositories[].username/password` | Expanded via `${...}` placeholders in [`config.example.yaml`](config.example.yaml) |
| `ENDMINISTATOR_WEBHOOK_URL` | `notify.webhook_url` | Expanded via `${...}` placeholder in [`config.example.yaml`](config.example.yaml) |
| `CONNECTIONS_COST_URL` | — | Test-only env var for `TestConnectionQueryCost` |

### Selected Built-in Defaults

From [`internal/config/config.go`](internal/config/config.go) and [`internal/config/applications.go`](internal/config/applications.go):

| Field | Default |
|---|---|
| `grafana.url` / `grafana.timeout` | `http://localhost:3000` / `20s` |
| `grafana.datasources.*_uid` | `prometheus`, `loki`, `tempo`, `pyroscope` |
| `agent.interval` / `agent.cooldown` | `2m` / `1h` |
| `agent.clusters` / `agent.state_file` | `["production", "dev"]` / `.endministator-state.json` |
| `helm.enabled` / `helm.check_upstream` | `true` / `true` |
| `helm.upstream_digest_interval` | `168h` |
| `helm.unknown_for` / `not_ready_for` / `escalate_after` | `5m` / `10m` / `30m` |
| `degradation.lookback` / `sustain_for` | `24h` / `5m` |
| `connections.baseline_window` / `current_window` / `step` | `1h` / `10m` / `5m` |
| `connections.max_baseline_points` / `query_backoff` / `liveness_window` | `60` / `10m` / `2m` |
| `connections.loki_namespaces` | `["default", "ingress-nginx", "flux-system"]` |
| `applications.enabled` / `shadow` | `false` / `true` |
| `applications.window` / `max_entries` / `history_retention` | `10m` / `1000` (max `4999`) / `168h` |
| `releases.enabled` / `default_apps_namespace` | `false` / `"default"` |
| `digest.enabled` / `interval` / `lookback` | `false` / `1h` / `1h` |
| `deployments.enabled` / `interval` / `max_items` | `false` / `2m` / `20` |
| `notify.stdout_format` / `include_maintenance` | `"text"` / `false` |
| `openrouter.enabled` / `base_url` / `model` | `false` / `https://openrouter.ai/api/v1` / `openrouter/free` |
| `openrouter.http_referer` | `https://github.com/FireAnomaly/deploy-watcher` |
| `telegram.enabled` / `api_url` / `rich_messages` | `false` / `https://api.telegram.org` / `true` |

See [`docs/INTEGRATIONS.md`](docs/INTEGRATIONS.md) for setup details and required metrics/labels.

---

## Project Structure

```text
.
├── cmd/endministator/        # CLI entrypoint (commands, flags, exit codes)
├── config.example.yaml       # Complete annotated YAML configuration example
├── docs/
│   ├── ARCHITECTURE.md       # System diagram, data model, and detection rules
│   ├── HOW_IT_WORKS.md       # Runtime pipeline, detectors, release tracker, board, digest
│   ├── INTEGRATIONS.md       # Setup & HTTP/Git contracts for external dependencies
│   └── PROVIDERS_DESIGN.md   # Proposed provider/adapter & external plugin design
├── internal/
│   ├── anomaly/              # Median/MAD Modified Z-score spike detection
│   ├── board/                # Pinned Telegram deploy board with state persistence
│   ├── bot/                  # Interactive Telegram bot, allowlist, ack/silence callbacks
│   ├── clients/              # HTTP, Grafana, Prometheus/VM, Loki, Tempo, Pyroscope, Helm/OCI, GitOps, OpenRouter, Telegram
│   ├── config/               # YAML loading, env expansion, defaults, and validation
│   ├── correlator/           # Root-cause grouping and v2 state persistence
│   ├── detect/               # Detector/Scanner abstractions and Arsenal wiring
│   │   ├── applications/     # Opt-in application error detector and log family parser
│   │   └── infra/            # Helm/Flux, degradation, and connection-spike detectors
│   ├── digest/               # Per-cluster hourly digest and weekly Helm/OCI digest
│   ├── engine/               # Control loop, BuildArsenal, cooldown, delivery, OpenRouter orchestration
│   ├── model/                # Core Finding, Incident, Report, CheckStatus, WatcherError types
│   ├── notify/               # Text/Markdown/JSON/Telegram HTML renderers and webhook dispatch
│   ├── releases/             # GitOps commit extraction, apply tracking, PostPushDiff
│   └── semver/               # SemVer parsing and constraint matching
├── go.mod
└── go.sum
```

---

## Usage Examples

### CLI Commands

```bash
# All enabled watchers
./endministator check --config config.yaml --format json --fail-on warning

# Individual watchers
./endministator helm --config config.yaml --gitops-dir ../gitops --no-upstream
./endministator degradation --config config.yaml --clusters production,dev
./endministator connections --config config.yaml
./endministator applications --config config.example.yaml --format text

# One step of the GitOps release tracker
./endministator releases --config config.yaml

# Continuous watch loop with notifications
./endministator watch --config config.yaml --interval 2m --verbose

# Interactive Telegram bot (plus optional background watch loop)
./endministator bot --config config.yaml --watch

# One-shot check with webhook / Telegram / Grafana annotation delivery
./endministator check --config config.yaml --notify

# Check with OpenRouter enabled via CLI flag
./endministator check --config config.yaml \
  --openrouter-api-key "$OPENROUTER_API_KEY" \
  --openrouter-base-url "https://openrouter.ai/api/v1" \
  --openrouter-model "openrouter/free"

# Print version
./endministator version
```

Other flags implemented in [`cmd/endministator/main.go`](cmd/endministator/main.go): `--tg-token`, `--tg-api-url`, `--tg-chat-id`, `--tg-thread-id`, `--tgproxy-url`.

One-shot exit codes:
- `0`: completed with no errors and no findings at or above `--fail-on`.
- `1`: `warning` found with `--fail-on warning`.
- `2`: `critical` found (with `--fail-on critical` or `warning`), or config/CLI/init error.
- `3`: collection, analysis, delivery, or state-save error (even with `--fail-on none`).

### Telegram Bot Commands

`/check`, `/helm`, `/degradation`, `/connections`, `/applications`, `/status`, `/releases`, `/ask <question>`, `/help`.

### API / Integrations

- **Inbound HTTP API**: none exists in this repository (`[TODO]`).
- **Public Go library (`pkg/`)**: none exists yet; all packages are under `internal/` (`[TODO]`, see [`docs/PROVIDERS_DESIGN.md`](docs/PROVIDERS_DESIGN.md)).
- **Outgoing Webhook (`notify.webhook_url`)**: `POST` JSON payload with `status`, `source`, `title`, `message`, `alerts`, and `incidents`, plus optional `X-THREAD-ID`, `X-CHAT-ID`, and `X-BOT-TOKEN` headers.
- **Outgoing `tgproxy` relay (`telegram.tgproxy_url`)**: `POST` JSON `{"message": "<html>"}` with `X-BOT-TOKEN`, `X-CHAT-ID`, and optional `X-THREAD-ID` headers. Full schemas are documented in [`docs/INTEGRATIONS.md`](docs/INTEGRATIONS.md).

---

## Testing, Deployment, and License

### Testing

```bash
go test ./...
go test -race ./...
```

Optional live query-cost check against a seeded VictoriaMetrics instance:

```bash
CONNECTIONS_COST_URL=http://127.0.0.1:18428 go test ./internal/detect/infra -run QueryCost -v
```

### Deployment

`[TODO]` — No `Dockerfile`, Kubernetes/Helm manifests, systemd unit, `Makefile`/`Taskfile`, or CI workflow exists in this repository yet. Build a standalone binary with `go build -o endministator ./cmd/endministator` and run it with `watch` or `bot`.

### License

`[TODO]` — No `LICENSE` file exists in this repository yet.

---

## Open Questions / `[TODO]`

- `[TODO]` Add a `LICENSE` file.
- `[TODO]` Decide whether to unify the binary/CLI/env naming (`endministator`) with the repository/module name (`deploy-watcher`).
- `[TODO]` Add deployment artifacts (`Dockerfile`, Helm chart or manifests, systemd unit) and CI workflows (tests, lint, build).
- `[TODO]` Add `AGENTS.md` / `CONTRIBUTING.md` and `Makefile` or `Taskfile` if desired.
- `[TODO]` Implement the public `pkg/` provider/adapter layer proposed in [`docs/PROVIDERS_DESIGN.md`](docs/PROVIDERS_DESIGN.md) if external plugins/SDK usage is needed.
