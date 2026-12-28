[English](PROVIDERS_DESIGN.md) | [Русский](PROVIDERS_DESIGN.ru.md)

# Дизайн прослойки провайдеров и адаптеров

> **Статус: Proposed / Design Doc.** Описанная ниже архитектура спроектирована, но **ещё не реализована в коде**. Текущая схема работы описана в [`HOW_IT_WORKS.md`](HOW_IT_WORKS.ru.md) и [`INTEGRATIONS.md`](INTEGRATIONS.ru.md).

---

## 1. Зачем нужна отдельная прослойка

Сейчас ядро жёстко связано с конкретными клиентами:

- `internal/detect.Arsenal` хранит указатели на конкретные структуры (`*clients.PrometheusClient`, `*clients.LokiClient`, `*clients.TempoClient`, `*clients.PyroscopeClient`, `*clients.GrafanaClient`, `*clients.HelmClient`, `*clients.OpenRouterClient`, `*clients.TelegramClient`).
- Инициализация всех клиентов зашита в `internal/engine.BuildArsenal(cfg)`.
- Пакеты `internal/detect/infra/helm.go` и `internal/releases/` напрямую вызывают пакетные функции `clients.SyncGitOpsRepo`, `clients.SyncGitOpsRepoLocked`, `clients.LockGitOpsRepo`, `clients.ScanGitOpsRepo`, `clients.GitHeadSHA`, `clients.GitCommitsBetween`, `clients.GitIsAncestor`, `clients.GitShowFile`.
- Внешний Go-модуль не может импортировать `internal/`, поэтому подключить собственные драйверы (например, ClickHouse, Elastic, ArgoCD, Ollama, корпоративный Git-API) без форка ядра сейчас невозможно.

---

## 2. Целевая структура пакетов

```text
pkg/
  model/          # Публичные доменные модели: Finding, Incident, Report, Evidence, CheckStatus, WatcherError
  provider/       # Публичные интерфейсы портов, DTO (VectorSample, LogEntry, TraceSummary, GitCommit...)
                  # и Registry драйверов (по аналогии с database/sql / Caddy)
  runner/         # Публичная точка входа Run(args []string, opts ...Option) — для сборки
                  # кастомного бинарника с внешними плагинами без форка

internal/
  clients/        # Существующие реализации (Prometheus/VM, Loki, Tempo, Pyroscope, Grafana, Helm/OCI, Git, OpenRouter, Telegram)
  providers/      # Регистрация встроенных драйверов в Registry и BuildArsenal(cfg, reg)
  detect/         # Arsenal держит интерфейсы из pkg/provider вместо *clients.*
  releases/       # Работает через provider.GitOpsSource
  digest/         # Работает через provider.LLMAnalyzer и provider.LogsSource
  engine/         # Не конструирует клиентов сам; получает готовый Arsenal
  bot/            # Работает через интерфейсы pkg/provider
```

---

## 3. Контракты портов (`pkg/provider`)

Минимальные интерфейсы, покрывающие реально используемые операции ядра:

| Порт | Методы | Встроенный драйвер | Примеры будущих драйверов |
|---|---|---|---|
| `MetricsSource` | `QueryInstant`, `QueryRange`, `LabelValues`, `ExploreURL` | `prometheus` (Prometheus / VictoriaMetrics / Grafana Proxy) | `thanos`, `mimir`, `clickhouse`, `datadog` |
| `LogsSource` | `QueryLogs`, `QueryMetricInstant`, `ExploreURL` | `loki` | `clickhouse`, `elasticsearch`, `opensearch` |
| `TracesSource` | `Search`, `ExploreURL` | `tempo` | `jaeger`, `clickhouse` |
| `ProfilesSource` | `QueryTopFunctions` | `pyroscope` | `parca` |
| `ControlPlane` | `Health`, `ListDatasources`, `ListActiveAlerts`, `CreateAnnotation` | `grafana` | custom control plane |
| `ChartRegistry` | `FetchHelmRepoCatalog`, `ListOCITags` | `helm` (HTTP `index.yaml` + OCI `/v2/`) | `harbor`, `artifactory` |
| `GitOpsSource` | `Lock`, `Sync`, `Scan`, `HeadSHA`, `CommitsBetween`, `IsAncestor`, `ShowFile` | `git` (локальный/управляемый Flux checkout) | `argocd`, `github`, `gitlab` |
| `LLMAnalyzer` | `Model`, `BaseURL`, `AnalyzeReport`, `AnalyzeIncident`, `AskQuestion`, `AnalyzeDigest` | `openrouter` | `openai`, `anthropic`, `ollama`, `vllm` |

Опциональные lifecycle-интерфейсы (проверяются через type assertion):

```go
type Closer interface {
    Close(ctx context.Context) error
}

type HealthChecker interface {
    Health(ctx context.Context) error
}
```

---

## 4. Реестр драйверов и подключение внешнего адаптера

### Регистрация драйвера

`pkg/provider` предоставляет `Registry` (и глобальный `DefaultRegistry`) с фабриками по каждому порту:

```go
type DriverConfig struct {
    Name    string
    Timeout time.Duration
    Options map[string]any // произвольные параметры из providers.<slot>.options
    Core    CoreConfig     // базовые поля из grafana/direct/helm/openrouter
}

provider.RegisterLogs("clickhouse", func(cfg provider.DriverConfig) (provider.LogsSource, error) {
    // инициализация клиента по cfg.Options
    return &clickhouseLogs{...}, nil
})

provider.RegisterLLM("ollama", func(cfg provider.DriverConfig) (provider.LLMAnalyzer, error) {
    return &ollamaLLM{...}, nil
})
```

### Подключение без форка ядра (отдельный бинарник)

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

Поверх тех же интерфейсов в будущем можно добавить **out-of-process** прокси-драйвер (HTTP/gRPC), не меняя код детекторов и движка.

---

## 5. Конфигурация `providers:` (обратная совместимость)

Новая секция полностью опциональна: если она не указана, автоматически подставляются встроенные драйверы со значениями из существующих секций `grafana`, `direct`, `helm`, `openrouter`.

```yaml
providers:
  metrics:
    driver: "prometheus"   # default
    options: {}
  logs:
    driver: "loki"         # напр. "clickhouse", "elasticsearch"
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
    driver: "git"          # напр. "argocd", "github"
    options: {}
  llm:
    driver: "openrouter"   # напр. "openai", "ollama"
    options: {}
```

---

## 6. Поэтапный план внедрения

1. **Этап 1 — Публичные контракты**: вынести `pkg/model` (type aliases в `internal/model` для мягкой миграции) и создать `pkg/provider` с интерфейсами, DTO и `Registry`.
2. **Этап 2 — Регистрация встроенных драйверов**: создать `internal/providers`, перенести `BuildArsenal` из `internal/engine`, обернуть `internal/clients/gitops.go` и `ScanGitOpsRepo` в реализацию `GitOpsSource`.
3. **Этап 3 — Перевод потребителей**: переключить `internal/detect`, `internal/releases`, `internal/digest`, `internal/engine`, `internal/bot` на интерфейсы `pkg/provider`.
4. **Этап 4 — Конфиг и `pkg/runner`**: добавить парсинг и валидацию секции `providers:` в `internal/config`, вынести `run(args)` из `cmd/endministator/main.go` в `pkg/runner`.
5. **Этап 5 — Тесты и примеры**: добавить fake-реализации для unit-тестов без `httptest` и пример внешнего драйвера.
