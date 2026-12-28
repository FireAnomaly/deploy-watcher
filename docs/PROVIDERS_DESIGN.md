[English](PROVIDERS_DESIGN.md) | [Русский](PROVIDERS_DESIGN.ru.md)

# Provider & Adapter Layer Design

> **Status: Proposed / Design Doc.** The architecture below is designed but **not yet implemented in code**. Current runtime behavior is documented in [`HOW_IT_WORKS.md`](HOW_IT_WORKS.md) and [`INTEGRATIONS.md`](INTEGRATIONS.md).

---

## 1. Motivation

Currently the core is coupled directly to concrete client implementations:

- `internal/detect.Arsenal` holds pointers to concrete structs (`*clients.PrometheusClient`, `*clients.LokiClient`, `*clients.TempoClient`, `*clients.PyroscopeClient`, `*clients.GrafanaClient`, `*clients.HelmClient`, `*clients.OpenRouterClient`, `*clients.TelegramClient`).
- Client wiring is hardcoded in `internal/engine.BuildArsenal(cfg)`.
- `internal/detect/infra/helm.go` and `internal/releases/` call package-level functions directly (`clients.SyncGitOpsRepo`, `clients.SyncGitOpsRepoLocked`, `clients.LockGitOpsRepo`, `clients.ScanGitOpsRepo`, `clients.GitHeadSHA`, `clients.GitCommitsBetween`, `clients.GitIsAncestor`, `clients.GitShowFile`).
- External Go modules cannot import `internal/`, so custom drivers (e.g. ClickHouse, Elasticsearch, ArgoCD, Ollama, or internal Git APIs) cannot be plugged in without forking the repository.

---

## 2. Target Package Layout

```text
pkg/
  model/          # Public domain models: Finding, Incident, Report, Evidence, CheckStatus, WatcherError
  provider/       # Public port interfaces, DTOs (VectorSample, LogEntry, TraceSummary, GitCommit...)
                  # and a driver Registry (similar to database/sql / Caddy)
  runner/         # Public entrypoint Run(args []string, opts ...Option) to build custom binaries
                  # with external plugins without forking

internal/
  clients/        # Existing implementations (Prometheus/VM, Loki, Tempo, Pyroscope, Grafana, Helm/OCI, Git, OpenRouter, Telegram)
  providers/      # Built-in driver registration in Registry and BuildArsenal(cfg, reg)
  detect/         # Arsenal holds pkg/provider interfaces instead of *clients.*
  releases/       # Uses provider.GitOpsSource
  digest/         # Uses provider.LLMAnalyzer and provider.LogsSource
  engine/         # Receives a constructed Arsenal instead of building clients
  bot/            # Uses pkg/provider interfaces
```

---

## 3. Port Interfaces (`pkg/provider`)

Minimal interfaces covering the operations actually used by the core:

| Port | Methods | Built-in driver | Example future drivers |
|---|---|---|---|
| `MetricsSource` | `QueryInstant`, `QueryRange`, `LabelValues`, `ExploreURL` | `prometheus` (Prometheus / VictoriaMetrics / Grafana Proxy) | `thanos`, `mimir`, `clickhouse`, `datadog` |
| `LogsSource` | `QueryLogs`, `QueryMetricInstant`, `ExploreURL` | `loki` | `clickhouse`, `elasticsearch`, `opensearch` |
| `TracesSource` | `Search`, `ExploreURL` | `tempo` | `jaeger`, `clickhouse` |
| `ProfilesSource` | `QueryTopFunctions` | `pyroscope` | `parca` |
| `ControlPlane` | `Health`, `ListDatasources`, `ListActiveAlerts`, `CreateAnnotation` | `grafana` | custom control plane |
| `ChartRegistry` | `FetchHelmRepoCatalog`, `ListOCITags` | `helm` (HTTP `index.yaml` + OCI `/v2/`) | `harbor`, `artifactory` |
| `GitOpsSource` | `Lock`, `Sync`, `Scan`, `HeadSHA`, `CommitsBetween`, `IsAncestor`, `ShowFile` | `git` (local/managed Flux checkout) | `argocd`, `github`, `gitlab` |
| `LLMAnalyzer` | `Model`, `BaseURL`, `AnalyzeReport`, `AnalyzeIncident`, `AskQuestion`, `AnalyzeDigest` | `openrouter` | `openai`, `anthropic`, `ollama`, `vllm` |

Optional lifecycle interfaces (checked via type assertion):

```go
type Closer interface {
    Close(ctx context.Context) error
}

type HealthChecker interface {
    Health(ctx context.Context) error
}
```

---

## 4. Driver Registry and External Adapters

### Registering a Driver

`pkg/provider` exposes a `Registry` (and global `DefaultRegistry`) with per-port factory functions:

```go
type DriverConfig struct {
    Name    string
    Timeout time.Duration
    Options map[string]any // arbitrary settings from providers.<slot>.options
    Core    CoreConfig     // baseline fields from grafana/direct/helm/openrouter
}

provider.RegisterLogs("clickhouse", func(cfg provider.DriverConfig) (provider.LogsSource, error) {
    // initialize client from cfg.Options
    return &clickhouseLogs{...}, nil
})

provider.RegisterLLM("ollama", func(cfg provider.DriverConfig) (provider.LLMAnalyzer, error) {
    return &ollamaLLM{...}, nil
})
```

### Extending Without Forking (Custom Binary)

```go
package main

import (
    "os"

    "github.com/FireAnomaly/deploy-watcher/pkg/runner"
    _ "my-org/watcher-plugins/clickhouse"
    _ "my-org/watcher-plugins/ollama"
)

func main() {
    os.Exit(runner.Run(os.Args[1:]))
}
```

An out-of-process HTTP/gRPC proxy driver can be layered on top of the same interfaces later without changing detectors or the engine.

---

## 5. `providers:` Config Section (Backward Compatible)

The new section is fully optional: when omitted, built-in drivers are wired automatically from the existing `grafana`, `direct`, `helm`, and `openrouter` sections.

```yaml
providers:
  metrics:
    driver: "prometheus"   # default
    options: {}
  logs:
    driver: "loki"         # e.g. "clickhouse", "elasticsearch"
    options: {}
  traces:
    driver: "tempo"
  profiles:
    driver: "pyroscope"
  control_plane:
    driver: "grafana"
  chart_registry:
    driver: "helm"
  gitops:
    driver: "git"          # e.g. "argocd", "github"
    options: {}
  llm:
    driver: "openrouter"   # e.g. "openai", "ollama"
    options: {}
```

---

## 6. Rollout Plan

1. **Phase 1 — Public contracts**: extract `pkg/model` (keep type aliases in `internal/model` during migration) and create `pkg/provider` with interfaces, DTOs, and `Registry`.
2. **Phase 2 — Built-in driver registration**: add `internal/providers`, move `BuildArsenal` out of `internal/engine`, and wrap `internal/clients/gitops.go` + `ScanGitOpsRepo` behind `GitOpsSource`.
3. **Phase 3 — Migrate consumers**: switch `internal/detect`, `internal/releases`, `internal/digest`, `internal/engine`, and `internal/bot` to `pkg/provider` interfaces.
4. **Phase 4 — Config & `pkg/runner`**: parse and validate `providers:` in `internal/config` and extract `run(args)` from `cmd/endministator/main.go` into `pkg/runner`.
5. **Phase 5 — Tests & examples**: add fake implementations for unit tests without `httptest` and a reference external driver.
