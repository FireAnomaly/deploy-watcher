[English](INTEGRATIONS.md) | [Русский](INTEGRATIONS.ru.md)

# Connecting External Dependencies

Step-by-step setup and protocol reference for every external system supported by `deploy-watcher` (Endministator).

> Complete configuration example: [`../config.example.yaml`](../config.example.yaml).
> Internal runtime pipeline: [`HOW_IT_WORKS.md`](HOW_IT_WORKS.md).
> Proposed provider/adapter layer: [`PROVIDERS_DESIGN.md`](PROVIDERS_DESIGN.md).

---

## 1. Grafana and Telemetry Stack

Two connection modes are supported for Prometheus/VictoriaMetrics, Loki, Tempo, and Pyroscope:

### Option A: Grafana Datasource Proxy (recommended to start)

A single Grafana Service Account Token provides access to all datasources via `/api/datasources/proxy/uid/<uid>`:

```yaml
grafana:
  url: "https://grafana.example.com"
  token: "${GRAFANA_TOKEN}"
  timeout: "20s"
  datasources:
    prometheus_uid: "prometheus"
    loki_uid: "loki"
    tempo_uid: "tempo"
    pyroscope_uid: "pyroscope"
```

1. In Grafana: **Administration → Users and access → Service accounts → Add service account**.
2. Role: `Viewer` (datasource reads and `/api/health`). If `notify.grafana_annotate_incidents: true`, grant annotation write permissions (`Editor` or `annotations:write`).
3. Create a token and pass it via `GRAFANA_TOKEN`.
4. Locate datasource UIDs in the Grafana UI URL (**Connections → Data sources → \<source\>**) or via `GET /api/datasources`.

### Option B: Direct Backend URLs

If the agent runs inside the monitoring network, set URLs under `direct` (any non-empty field overrides Grafana Proxy for that signal; `grafana.url` is still used for Explore links and annotations):

```yaml
direct:
  victoriametrics_url: "http://victoriametrics:8428"
  loki_url: "http://loki:3100"
  tempo_url: "http://tempo:3200"
  pyroscope_url: "http://pyroscope:4040"
```

> At least one of `grafana.url` or `direct.victoriametrics_url` must be configured.

### HTTP Endpoints Used

| Client | Endpoint | Purpose |
|---|---|---|
| `GrafanaClient` | `GET /api/health` | Health and version check (`/status`) |
| `GrafanaClient` | `GET /api/datasources` | List datasources |
| `GrafanaClient` | `GET /api/alertmanager/grafana/api/v2/alerts?active=true` | Active Grafana Alerting alerts |
| `GrafanaClient` | `POST /api/annotations` | Publish incident annotations |
| `PrometheusClient` | `GET <prefix>/api/v1/query` | Instant PromQL/MetricsQL queries |
| `PrometheusClient` | `GET <prefix>/api/v1/query_range` | Range queries for `connections` |
| `PrometheusClient` | `GET <prefix>/api/v1/label/<label>/values` | Label value lookups |
| `LokiClient` | `GET <prefix>/loki/api/v1/query_range` | Log queries (`flux-system`, samples, `applications`) |
| `LokiClient` | `GET <prefix>/loki/api/v1/query` | Instant LogQL metric queries (`count_over_time`) |
| `TempoClient` | `GET <prefix>/api/search` | Search error and slow traces |
| `PyroscopeClient` | `GET <prefix>/pyroscope/render` | Flamebearer JSON for top self-time functions |

`<prefix>` is `""` for direct URLs or `"/api/datasources/proxy/uid/<uid>"` via Grafana Proxy.

The HTTP client does not retry `5xx` responses to avoid doubling load on overloaded backends (for example, a `504` on an expensive range query).

### Expected Metrics and Labels

- **Cluster label**: `cluster` (`connections` skips series without a `cluster` label).
- **Flux / Helm**: `gotk_resource_info`, `workqueue_depth{job="flux"}`, `controller_runtime_reconcile_errors_total`, `kube_deployment_created{namespace="flux-system"}`.
- **Kubernetes / nodes**: `kube_node_status_condition`, `node_cpu_seconds_total`, `node_memory_MemAvailable_bytes`, `node_memory_MemTotal_bytes`, `node_filesystem_{avail,size}_bytes`, `node_nf_conntrack_entries*`, `kube_pod_container_status_*`, `kube_pod_status_phase`, `kube_deployment_{spec_replicas,status_replicas_available}`, `container_cpu_cfs_*`, `kubelet_volume_stats_*`.
- **Stack & RED**: `up`, `caddy_reverse_proxy_upstreams_healthy`, `caddy_http_request_*`, `kafka_brokers`, `kafka_topic_partition_leader`, `kafka_consumergroup_lag`, `kafkax_consumer_partition_stalled`, `mysql_up`, `mysql_replication_status`, `rpc_{server,client}_call_duration_seconds_*`.
- **Loki logs**: labels `cluster`, `namespace`, `service_name`, `level`.

---

## 2. GitOps Repository (Flux)

Used for GitOps drift checks (`helm`) and required when `releases.enabled: true`. Two **mutually exclusive** modes are supported:

### Option 1: Local Checkout (Read-only)

```yaml
helm:
  gitops_repo_path: "/path/to/gitops"
```

Or pass `--gitops-dir /path/to/gitops`. The agent never runs `git fetch`/`pull` on a manual checkout.

### Option 2: Agent-managed Clone

```yaml
helm:
  gitops_repo_url: "ssh://git@github.com/org/gitops.git"
  gitops_repo_dir: ""   # empty = ~/.cache/endministator/gitops
  gitops_repo_ref: ""   # empty = default branch
  gitops_clusters: ["production", "dev"]
```

- Clones with `git clone --quiet` (adding `--branch <ref> --single-branch` if `gitops_repo_ref` is set).
- Before each scan / release step, runs `fetch --prune` and `reset --hard FETCH_HEAD` (when `ref` is set) or `pull --ff-only` (when `ref` is empty). Do not point this at a developer working tree.
- Invokes `git` with `GIT_TERMINAL_PROMPT=0` and defaults `GIT_SSH_COMMAND` to `"ssh -o BatchMode=yes"` (override `GIT_SSH_COMMAND` in the environment if needed).
- Sync failures are surfaced as watcher errors; no drift is claimed for that pass.

### Expected Layout for `releases`

- `apps/<cluster>/*.yaml` → kustomization `apps`; missing `metadata.namespace` falls back to `releases.default_apps_namespace` (`"default"`).
- `infrastructure/<cluster>/*.yaml` → kustomization `infrastructure`.
- `clusters/...` → kustomization `flux-system`.
- Ignored files: `kustomization.yaml`/`kustomization.yml`, `*.sops.yaml`, `*.enc.yaml`.
- Optional commit body trailers: `Flux-Env`, `Triggered-By`, `Source`.

---

## 3. Helm Repositories and OCI Registries

Chart sources are auto-discovered from `gotk_resource_info` (`HelmRepository`). Use `helm.repositories` to override URLs or supply credentials (name-based overrides apply across all clusters and namespaces):

```yaml
helm:
  check_upstream: true
  repositories:
    - name: "grafana"
      type: "helm"
      url: "https://grafana.github.io/helm-charts"
    - name: "app-charts"
      type: "oci"
      url: "oci://registry.example.com/charts"
      username: "${OCI_REGISTRY_USER}"
      password: "${OCI_REGISTRY_PASSWORD}"
  pinned_charts:
    kube-state-metrics:
      version: "5.16.4"
      reason: "Kubernetes 1.24 compatibility"
```

- **Helm (`type: helm`)**: fetches `<url>/index.yaml` and compares versions with SemVer 2.0 (ignoring prereleases).
- **OCI (`type: oci`)**: queries `/v2/<repo>/tags/list` with Basic Auth and Bearer token challenge (`WWW-Authenticate`). Pagination is capped at **5 pages**; hitting a further page reports an incomplete-catalog error.

---

## 4. OpenRouter and Compatible LLM Proxies

```yaml
openrouter:
  enabled: false # Explicit opt-in required (or --openrouter-api-key flag)
  base_url: "${OPENROUTER_BASE_URL:-https://openrouter.ai/api/v1}"
  api_key: "${OPENROUTER_API_KEY}"
  model: "openrouter/free"
  http_referer: "https://github.com/FireAnomaly/deploy-watcher"
  include_evidence_samples: false
  timeout: "60s"
  max_tokens: 4096
```

- Setting `OPENROUTER_API_KEY` alone does **not** enable LLM calls when `enabled: false`.
- Point `base_url` / `OPENROUTER_BASE_URL` / `--openrouter-base-url` at any OpenRouter-compatible endpoint or proxy.
- `http_referer` sets the `HTTP-Referer` header.
- `Evidence.Samples` are excluded by default. When `include_evidence_samples: true` (or `digest.include_log_samples: true`), exported text goes through best-effort redaction (keys, tokens, JWT, PEM, email, IPs, phone numbers), which does not guarantee complete anonymization; use an internal LLM endpoint for sensitive infrastructure.

---

## 5. Telegram Bot API, `tgproxy`, and Webhook

### Direct Telegram Bot API

```yaml
telegram:
  enabled: false # auto-enabled when bot_token and chat_id (or tgproxy_url) are set
  bot_token: "${TELEGRAM_BOT_TOKEN}"
  api_url: "${TELEGRAM_API_URL:-https://api.telegram.org}"
  chat_id: "${TELEGRAM_CHAT_ID}"
  thread_id: "${TELEGRAM_THREAD_ID}"
  thread_ids:
    helm: "101"
    degradation: "102"
    connection: "103"
  allowed_chat_ids: []   # allowlist, numeric chat_id, or allow_all_chats: true is required
  allow_all_chats: false
  poll_timeout: "25s"
  watch_on_bot: true
  rich_messages: true
```

- Bot refuses to start unless `allowed_chat_ids`, a numeric `chat_id`, or `allow_all_chats: true` is configured.
- Supergroup topic routing is configured via `thread_ids` (`helm`, `degradation`, `connection`).
- For `deployments.enabled: true`, grant the bot permission to pin messages (`pinChatMessage`) and read chat info (`getChat`).
- `rich_messages: true` uses `sendRichMessage` (up to 32k chars) and falls back automatically to chunked `sendMessage` (≤ 3800 visible UTF-16 code units) when unsupported or when `tgproxy_url` is set.
- Bot commands: `/check`, `/helm`, `/degradation`, `/connections`, `/applications`, `/status`, `/releases`, `/ask <question>`, `/help`.

### HTTP Alert Relay (`tgproxy`)

When direct Bot API access is unavailable or push alerts go through a relay:

- Set `telegram.tgproxy_url` (or `TGPROXY_URL` / `--tgproxy-url`).
- Protocol: `POST <tgproxy_url>` with JSON `{"message": "<html>"}` and headers:
  - `X-BOT-TOKEN: <bot_token>`
  - `X-CHAT-ID: <chat_id>`
  - `X-THREAD-ID: <thread_id>` (when set)
- Inline keyboards (`ack`/`silence`) and `sendRichMessage` are not supported over `tgproxy`; classic HTML is sent instead.

### Generic Webhook (`notify.webhook_url`)

- Protocol: `POST <webhook_url>` (`Content-Type: application/json`, `10s` timeout).
- Optional headers (from `notify`): `X-THREAD-ID`, `X-CHAT-ID`, `X-BOT-TOKEN`.
- Request payload (Grafana/tgproxy webhook compatible):

```json
{
  "status": "firing",
  "source": "endministator",
  "title": "Endministator: 1 infrastructure issue(s)",
  "message": "<markdown report>",
  "alerts": [
    {
      "status": "firing",
      "labels": {
        "alertname": "...",
        "severity": "critical",
        "category": "helm",
        "cluster": "production",
        "service": "..."
      },
      "annotations": {
        "summary": "...",
        "description": "...",
        "dashboard_url": "https://grafana.example.com/explore?..."
      },
      "startsAt": "2026-12-28T00:00:00Z",
      "fingerprint": "..."
    }
  ],
  "incidents": [ "...structured model.Incident[]..." ]
}
```

---

## 6. Environment Variables and CLI Flags

YAML supports `${VAR}` and `${VAR:-default}` expansion when loaded.

Precedence: **CLI flags → environment variables → YAML config → built-in defaults** (secret fields from env only apply when the YAML value is empty).

| Environment variable | CLI flag | Config field |
|---|---|---|
| `GRAFANA_URL` | — | `grafana.url` |
| `GRAFANA_TOKEN` | — | `grafana.token` (if empty) |
| `VICTORIAMETRICS_URL` | — | `direct.victoriametrics_url` |
| `LOKI_URL` | — | `direct.loki_url` |
| `TEMPO_URL` | — | `direct.tempo_url` |
| `PYROSCOPE_URL` | — | `direct.pyroscope_url` |
| `OPENROUTER_API_KEY` | `--openrouter-api-key` | `openrouter.api_key` (flag also sets `enabled: true`) |
| `OPENROUTER_BASE_URL` | `--openrouter-base-url` | `openrouter.base_url` |
| `OPENROUTER_MODEL` | `--openrouter-model` | `openrouter.model` |
| `TELEGRAM_BOT_TOKEN` | `--tg-token` | `telegram.bot_token` |
| `TELEGRAM_API_URL` | `--tg-api-url` | `telegram.api_url` |
| `TELEGRAM_CHAT_ID` | `--tg-chat-id` | `telegram.chat_id` |
| `TELEGRAM_THREAD_ID` | `--tg-thread-id` | `telegram.thread_id` |
| `TGPROXY_URL` | `--tgproxy-url` | `telegram.tgproxy_url` |
| `OCI_REGISTRY_USER` / `OCI_REGISTRY_PASSWORD` | — | expanded in `helm.repositories[].username/password` |
| `ENDMINISTATOR_WEBHOOK_URL` | — | expanded in `notify.webhook_url` |
