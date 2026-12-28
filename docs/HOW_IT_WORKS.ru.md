[English](HOW_IT_WORKS.md) | [Русский](HOW_IT_WORKS.ru.md)

# Как работает Deploy Watcher (Endministator)

Практическое описание жизненного цикла, конвейера сканирования, детекторов, трекера релизов и доставки уведомлений.

> См. также:
> - [`INTEGRATIONS.md`](INTEGRATIONS.ru.md) — как подключать Grafana, хранилища телеметрии, GitOps, Helm/OCI, OpenRouter, Telegram и Webhook.
> - [`ARCHITECTURE.md`](ARCHITECTURE.ru.md) — архитектурная схема и детальные правила детекции.
> - [`PROVIDERS_DESIGN.md`](PROVIDERS_DESIGN.ru.md) — проект прослойки провайдеров/адаптеров и реестра внешних драйверов (Proposed).

---

## 1. Режимы запуска и команды CLI

Точка входа — `cmd/endministator/main.go`:

| Команда | Режим | Что делает |
|---|---|---|
| `check` | one-shot | Запускает все включённые детекторы (`helm`, `degradation`, `connections`, `applications`), выводит отчёт (`text`/`markdown`/`json`). С `--notify` отправляет уведомления. |
| `helm` | one-shot | Только проверка актуальности Helm/OCI, готовности Flux и GitOps-дрифта. |
| `degradation` | one-shot | Только деградация узлов, подов, стека (Caddy/Kafka/MySQL) и RED (gRPC/HTTP 5xx). |
| `connections` | one-shot | Только всплески ошибок соединений по метрикам (`QueryRange`) и логам Loki. |
| `applications` | one-shot | Только явно настроенные прикладные цели (opt-in, с проверкой контрактов телеметрии). |
| `releases` | one-shot | Один шаг трекера GitOps-релизов (`releases.Tracker.Step`): читает новые коммиты, продвигает `APPLYING`/`WATCHING` и отправляет карточки. |
| `watch` | daemon | Непрерывный цикл с интервалом `agent.interval` (или `--interval`), cooldown-дедупликацией и доставкой уведомлений. |
| `bot` | daemon | Интерактивный Telegram-бот (`/check`, `/helm`, `/degradation`, `/connections`, `/applications`, `/status`, `/releases`, `/ask`, `/help`) + опциональный фоновый `watch` (`--watch` / `telegram.watch_on_bot: true`). |
| `version` | info | Выводит версию бинарника. |

Таймаут одного `check`/`helm`/`degradation`/`connections`/`applications`/`releases` запуска — `2m`, завершение по `SIGINT`/`SIGTERM`.

### Коды завершения однократных команд

| Код | Значение |
|---|---|
| `0` | Проверка завершена без ошибок источников и без находок выше порога `--fail-on`. |
| `1` | Есть `warning` при `--fail-on warning`. |
| `2` | Есть `critical` (при `--fail-on critical` или `warning`), либо ошибка конфигурации / CLI-аргументов / инициализации. |
| `3` | Ошибка сбора, анализа, доставки или сохранения состояния — **даже при `--fail-on none`**. |

Для `releases`: возвращается `0` при успешном шаге (ошибки отдельных запросов отражаются в `errors=<N>` stdout) и `2` при ошибке загрузки конфигурации или состояния.

---

## 2. Конвейер одного скана (`Engine.RunOnce`)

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

Ключевые гарантии:

1. **Конкурентное обнаружение (`internal/detect`)**:
   - `Scanner` запускает все активные детекторы параллельно через `github.com/yaitoo/async`.
   - `Detection` содержит `Findings`, `Errors`, `Checks` (для `StatusReporter`, например `applications`) и `Duration`.
   - `ScanResult.Completed()` возвращает только те детекторы, у которых `len(Errors) == 0`.
2. **Никакого ложного восстановления**:
   - Ошибка источника формирует отдельный инцидент категории `observability`.
   - Отсутствие инцидента закрывает его **только** для выбранных кластеров и **только** если соответствующий детектор завершился без ошибок.
3. **Корреляция (`internal/correlator`)**:
   - Находки с одинаковым `RootCauseKey` схлопываются в один `Incident`; находки с `AffectedByKey` прикрепляются к корневой причине как `Impacted`.
   - Пример: недоступный `HelmRepository` поглощает зависимые `HelmChart`, `HelmRelease` и `Kustomization`, ожидающие этот источник; шторм Kafka из ≥3 сервисов схлопывается в `kafka:<host>` (если задан `connections.kafka_broker_hosts`).
4. **Состояние v2 (`agent.state_file`)**:
   - Атомарная запись (`0600`) с версией схемы `version`, записями инцидентов `records` (включая `acked_revision`, `silenced_until` и независимые delivery-подтверждения по получателям) и историей семейств прикладных ошибок `application_families`.
   - Один state-файл рассчитан на **один процесс**. Внутри одного процесса (например, бот + фоновый `watch`) операции сканирования и сохранения сериализуются.
   - Доставка не `exactly-once`: сбой между отправкой и записью state может привести к повтору на следующем цикле.
5. **Независимый cooldown**:
   - Webhook, каждый Telegram-топик и Grafana annotations отслеживают `last_notified_at` раздельно. Сбой одного канала не блокирует другие и не подавляет повторную попытку для упавшего канала.
   - Переход `critical → warning → critical` создаёт новую ревизию и отправляется немедленно.

---

## 3. Режимы доставки (`DeliveryMode`)

Каждый детектор и часть подпроверок настраиваются отдельно в `config.yaml`:

| Режим | Поведение |
|---|---|
| `realtime` | Находки уходят в push-уведомления сразу (с учётом `hold_for`/`sustain_for`/`cooldown`). |
| `digest` | Находки помечаются `DigestOnly = true` — не спамят в realtime push, но остаются в отчётах, деплой-борде и периодической сводке `digest`. |
| `weekly` | Только для `helm.upstream_mode`: раз в `helm.upstream_digest_interval` (по умолчанию `168h`) отправляется сводный дайджест устаревших чартов. Первый запуск только фиксирует метку времени в `<state_file>.helm-weekly.json`. |
| `enrichment` | Только для `connections.mode`: фоновый watcher не шлёт отдельные алерты, но его функции вызываются точечно при деградации/после релизов (`EnrichServiceConnections`). |
| `off` | Проверка отключена. |

Для `degradation` поддерживается гранулярная настройка по правилам:

```yaml
degradation:
  mode: "realtime"
  default_rule_mode: "digest"
  rule_modes:
    node_not_ready: "realtime"
    cpu_throttling: "off"
```

Порядок приоритета: `rule_modes[<stage>]` → `default_rule_mode` → `mode` → `realtime`.

---

## 4. Как работает каждый детектор

### 4.1. `helm` (`internal/detect/infra/helm.go`)
- Читает `gotk_resource_info` (HelmRelease, HelmChart, HelmRepository, GitRepository, OCIRepository, Kustomization) из Prometheus/VictoriaMetrics.
- **Классификация `ready=False`**: подтягивает свежие логи из Loki (`namespace="flux-system"`).
  - Раскатка (`InProgress`) или отсутствие логов → `warning` с удержанием `helm.not_ready_for` (default `10m`).
  - Явные ошибки (`401/403`, `connection refused`, `not found`, `status: 'False'`) → `critical` сразу.
  - Непрерывная неготовность дольше `helm.escalate_after` (default `30m`) → эскалация в `critical`.
  - `Unknown` удерживается `helm.unknown_for` (default `5m`).
  - `helm.severity_overrides` (первое совпадение по `cluster`/`namespaces`/`kinds`, с поддержкой `!exclude`) применяется последним и может переопределить даже эскалированный `critical`.
- **Upstream freshness (`helm.check_upstream`)**: проверяет HTTP `index.yaml` и OCI `/v2/<repo>/tags/list` (с Bearer auth и лимитом в 5 страниц пагинации), учитывает `pinned_charts`, группирует релизы на общем чарте.
- **Drift и слепые зоны**: сравнивает `HelmChart.revision != HelmRelease.revision`, версии между кластерами (`compare_clusters`), манифесты в GitOps-репозитории (SemVer-ограничения и точное сравнение `image.tag`), а также `workqueue_depth` и отсутствие `gotk_resource_info` при работающем `flux-system`.
- Плановые находки (устаревшие чарты, `pinned_charts`, GitOps drift) помечаются как `Maintenance` и не уходят в push без `notify.include_maintenance: true`.

### 4.2. `degradation` (`internal/detect/infra/degradation.go`)
- **Узлы**: `NotReady`, CPU, Memory, Disk (с исключениями `degradation.node_disk_ignore`), `conntrack`.
- **Поды и хранилища**: `OOMKilled`, `CrashLoopBackOff`/`ImagePullBackOff`/`CreateContainer*`, `Pending`/`Unknown`, нехватка реплик Deployment, CPU throttling, PVC usage. Переходные условия (`Pending`/`Unknown`, нехватка реплик, throttling) удерживаются `degradation.sustain_for` (default `5m`).
- **Стек и зависимости**: `max_over_time(up[<sustain_for>]) == 0` (одиночный пропуск скрапа не алертит), Caddy upstreams, Kafka (брокеры, лидеры партиций, растущий lag, `kafkax_consumer_partition_stalled`), MySQL (доступность и репликация).
- **RED**: gRPC error rate и p95 (абсолютный порог или `> grpc_anomaly_multiplier` к 24h-медиане при RPS > `grpc_min_rps`), HTTP 5xx. Для деградировавших сервисов запрашиваются трейсы Tempo и горячие функции Pyroscope.

### 4.3. `connections` (`internal/detect/infra/connections.go`)
- Опрашивает `QueryRange` (baseline `baseline_window` vs `current_window`) по сети/ядру (`ListenDrops`, `TCPSynRetrans`, `conntrack`, дропы контейнеров), gRPC (`UNAVAILABLE`/`DEADLINE_EXCEEDED`), Kafka, пулам БД, MySQL, Caddy 502–504, VictoriaMetrics scrape и SMTP.
- Детектор `internal/anomaly` использует робастную статистику: Median + MAD Modified Z-score + ratio + min floor + режим zero-to-burst.
- **Защита нагрузки**: ограничение шагов `max_baseline_points` (default `60`), `query_backoff` (default `10m`) для упавших сигналов, HTTP-клиент не ретраит 5xx.
- **Защита от мёртвых серий**: проверка живости `liveness_window` (default `2m`) отбрасывает всплеск, если у счётчиков нет свежего сэмпла (`rate()` иначе экстраполирует последние значения удалённого пода).
- **Атрибуция и штормы**: серии без label `cluster` пропускаются; в текст добавляются `namespace`/`pod`/`instance`/`host`. При ≥3 сервисах с ошибками Kafka/БД синтезируется шторм (`kafka:<host>` если кластер задан в `connections.kafka_broker_hosts`, иначе `cluster-kafka-storm:<cluster>`).
- Дополнительно ищет всплески connection-ошибок в логах Loki по `connections.loki_namespaces`.

### 4.4. `applications` (`internal/detect/applications`)
- Opt-in (`enabled: false`, `shadow: true` по умолчанию во встроенных дефолтах).
- Запрашивает из Loki регистронезависимые `ERROR|FATAL|PANIC` по точному `(cluster, namespace, service_name)` с `max_entries + 1` для обнаружения усечённой выборки.
- Группирует записи в устойчивые семейства ошибок (метод, нормализованный маршрут, статус/класс) без `trace_id`, pod и query strings; сырые сообщения не сохраняются и проходят best-effort redaction.
- Пустая выборка логов считается `healthy` **только** если все `telemetry[].query` вернули валидный и свежий Unix timestamp (`<= max_age`); иначе `unknown`.
- В режиме `shadow: true` находки видны в отчётах и `/applications`, но изолированы от push, Grafana annotations и LLM (включая `/ask`).

---

## 5. Трекер релизов и `PostPushDiff` (`internal/releases`)

Когда `releases.enabled: true` (требует `helm.gitops_repo_url` или `helm.gitops_repo_path`), на каждом цикле `watch` / `bot --watch` (или вручную через команду `releases`) выполняется `Tracker.Step`:

```mermaid
stateDiagram-v2
    [*] --> Applying: новый коммит в GitOps
    Applying --> Watching: gotk_resource_info подтвердил SHA
    Applying --> Reported: apply_timeout * 3 (apply_failed)
    Watching --> Watching: fast_check (через fast_check_at)
    Watching --> Reported: full_check (через full_check_at)
```

1. **Обнаружение коммита** (`gitdiff.go`):
   - Сравнивает `HEAD` с `last_seen_sha` в `<state_file>.releases.json` (при первом запуске просто запоминает `HEAD`, не переигрывая историю).
   - Парсит изменённые YAML-манифесты (`HelmRelease`, `Deployment`, `StatefulSet`, `DaemonSet`, пропуская `kustomization.yaml` и `*.sops.yaml`/`*.enc.yaml`).
   - Кластер определяется из сегментов пути или git-трейлера `Flux-Env`; namespace для `apps/` без `metadata.namespace` берётся из `releases.default_apps_namespace` (default `"default"`).
   - Фиксируются diff по `image.tag`, `chart.version` и факту изменения `spec.values`.
2. **Ожидание применения** (`APPLYING`):
   - Проверяет `gotk_resource_info{cluster=...}` и ancestry через `git merge-base --is-ancestor`.
   - При задержке ≥ `releases.apply_timeout` шлёт карточку с ошибками из Loki (`namespace="flux-system"`); через `3 * apply_timeout` закрывает как `apply_failed`.
3. **Анализ после деплоя** (`WATCHING`, `diff.go`):
   - Сравнивает baseline окно `[AppliedAt - baseline_start, AppliedAt - baseline_end]` с post окном (`[AppliedAt, now]` для fast check; `[AppliedAt + post_start, AppliedAt + full_check_at]` для full check).
   - Проверяет: рестарты, `OOMKilled`, waiting reasons (`CrashLoopBackOff`/`ImagePullBackOff`/`ErrImagePull`), недоступные реплики, новые семейства и всплески ошибок в Loki (`log_spike_ratio`, `log_spike_min_count`), рост gRPC error rate и p95, рост памяти (`memory_growth_warn_pct`, `memory_growth_min_mb`), а также при проблемах подтягивает трейсы Tempo, top-функции Pyroscope и connection enrichment.
   - При `fast_check` отправляет карточку только при наличии проблем; при `full_check` — при проблемах или если `releases.notify_on_ok: true`.

---

## 6. Борд, дайджесты, кнопки и AI-анализ

- **Закреплённый деплой-борд (`internal/board`)**: при `deployments.enabled: true` раз в `deployments.interval` (default `2m`) редактирует одно закреплённое сообщение в Telegram (`message_id` хранится в `deployments.state_file`). Показывает только `helm`/`deployment`/`pod`/`container`-находки (включая `maintenance`); PVC, ноды, Kafka и MySQL в борд не попадают. Если сообщение открепили — перепинивает; если удалили — создаёт и закрепляет заново.
- **Периодическая сводка (`internal/digest`)**: при `digest.enabled: true` раз в `digest.interval` (default `1h`) шлёт отдельное rich-сообщение на каждый кластер из `digest.clusters`: активные инциденты/проверки этого кластера, агрегат `level=error` из Loki за `digest.lookback`, опциональные примеры логов (`digest.include_log_samples`) и AI-резюме. Первый раз срабатывает через один интервал после старта.
- **Inline-кнопки в Telegram**: под push-алертами добавляются `✅ Ack` (отключает напоминания для текущей ревизии инцидента до эскалации/нового цикла) и `🔕 1ч / 4ч / 24ч` (глушит инцидент до указанного времени независимо от эскалации). Callback'и принимаются только из разрешённых чатов.
- **OpenRouter AI-анализ (`internal/clients/openrouter.go`)**: включается **только явно** (`openrouter.enabled: true` или `--openrouter-api-key`). Анализирует строго тот срез `warning`/`critical` инцидентов, который реально отправляется конкретному получателю/топику. По умолчанию `Evidence.Samples` не отправляются (`include_evidence_samples: false`); весь контекст проходит best-effort regex-redaction.
