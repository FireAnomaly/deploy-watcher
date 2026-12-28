[English](ARCHITECTURE.md) | [Русский](ARCHITECTURE.ru.md)

# Endministator — Архитектура автономного агента мониторинга Grafana

> См. также: [`HOW_IT_WORKS.md`](HOW_IT_WORKS.ru.md) (пошаговая работа подсистем), [`INTEGRATIONS.md`](INTEGRATIONS.ru.md) (подключение внешних зависимостей), [`PROVIDERS_DESIGN.md`](PROVIDERS_DESIGN.ru.md) (проект слоя адаптеров и реестра драйверов).

## 1. Цель и зона ответственности

**Endministator** — автономный наблюдательный агент (control-loop service + CLI), который непрерывно анализирует весь стек наблюдаемости за Grafana и выявляет деградации, инфраструктурные расхождения, аномалии и всплески ошибок до или одновременно с эскалацией инцидентов, обогащая каждое срабатывание доказательной базой (RCA — Root Cause Analysis).

### Арсенал источников данных

| Сигнал | Система | Назначение в агенте | Доступ |
|---|---|---|---|
| **Метрики** | VictoriaMetrics / Prometheus (`uid: prometheus`) | Instant/Range PromQL & MetricsQL: baseline vs current, MAD z-score, Flux/K8s/Node/RED/Pool/TCP | Grafana Proxy или прямой HTTP `:8428` |
| **Логи** | Loki (`uid: loki`) | Ошибки Flux, connection-всплески, устойчивые семейства прикладных ошибок с безопасной диагностикой | Grafana Proxy или прямой HTTP `:3100` |
| **Трейсы** | Tempo (`uid: tempo`) | Поиск ошибочных и медленных спанов, определение проблемного downstream-вызова при деградации latency | Grafana Proxy или прямой HTTP `:3200` |
| **Профили** | Pyroscope (`uid: pyroscope`) | Сравнение профилей (`process_cpu`, `wall`, `goroutines`, `mutex:delay`, `inuse_space`) между окном деградации и baseline | Grafana Proxy или прямой HTTP `:4040` |
| **Control Plane** | Grafana API | Проверка здоровья датасорсов, список firing/pending/error алертов, публикация аннотаций | HTTP API (`Bearer glsa_...`) |
| **Helm / GitOps** | Helm `index.yaml`, OCI `/v2/` API, локальный/управляемый GitOps repo | Проверка актуальности версий чартов vs upstream и Git-манифестов против live `gotk_resource_info`; управляемый клон обновляется перед сканом | HTTPS / OCI Registry / FS / Git over SSH |

---

## 2. Архитектурная схема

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

## 3. Модель данных и цикл работы

### 3.1. Единый цикл анализа (`RunOnce`)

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
    Note over C: Группировка следствий к первопричине:<br/>напр. HelmRepo timeout -> HelmRelease NotReady<br/>или Kafka down -> connect errors
    C-->>E: []Incident
    E->>S: Observe(incidents, successful watcher scopes)
    E->>S: Pending(destination, cooldown)
    E->>N: Dispatch pending incidents per destination
    N-->>E: Delivery result
    E->>S: MarkDelivered only on success
    E->>S: Save observations and acknowledgements
```

Состояние обнаружения отделено от подтверждений доставки. Webhook, каждый Telegram-топик и Grafana annotations имеют собственный cooldown; сбой одного получателя не подавляет повторы для него и не дублирует доставку успешным получателям.
Переход `critical → warning → critical` создаёт новую ревизию для отправки. После подтверждённого восстановления повторное появление начинает новый жизненный цикл.
Отсутствующие инциденты разрешаются только в выбранных кластерах и только после успешного скана соответствующего watcher: ошибка источника не доказывает восстановление.
Ошибки watcher порождают отдельные `observability`-инциденты. Однократная команда при ошибках возвращает `3` независимо от фильтра severity; ошибки отправки annotations также входят в отчёт.
Подтверждения записываются после отправки, поэтому при crash между отправкой и сохранением возможны дубли; exactly-once не гарантируется. Один state-файл предназначен для одного процесса.
Для включённого прикладного watcher Observe/Save выполняются и без отправки: иначе разовые команды теряли бы историю типов. Несколько Engine бота внутри процесса сериализуют такие сканы и перечитывают состояние; это не межпроцессная блокировка.

### 3.2. Граница модуля обнаружения (`internal/detect`)

Обнаружение отделено от реакции на него. Пакет `internal/detect` владеет интерфейсом `Detector`, арсеналом клиентов и `Scanner`: детекторы (`detect/infra`, `detect/applications`) запускаются конкурентно через `github.com/yaitoo/async`, а `Scanner.Notify` сообщает о наборе алертов сразу по завершении детектора. `ScanResult` агрегирует findings, ошибки, статусы проверок и список детекторов, завершившихся без ошибок. Корреляция, cooldown, состояние, LLM и отправка (webhook, Telegram, Grafana annotations) остаются в `internal/engine`: модуль обнаружения сам ничего не отправляет. Детектор, вернувший ошибку, не считается завершившим область — отсутствие findings в нём не доказывает восстановление.

### 3.3. Принципы детекции без ложного шума

1. **Статистический контроль фонового шума в `connections`.**
   В продакшене всегда есть фоновый шум (например, постоянные `0.2 pkt/s` дропы на Calico или фоновые TCP retransmits). Детектор вспышек (`internal/anomaly`) использует робастную статистику:
   - Окно baseline (по умолчанию `[now-1h : now-10m]`) vs текущее окно (`[now-10m : now]`). Число шагов на сигнал ограничено `connections.max_baseline_points` (60): широкое окно автоматически опрашивается более крупным шагом. Это защита от перегрузки VictoriaMetrics дорогими range-запросами по `container_*` и node-сериям. Упавший сигнал не повторяется каждый скан: он удерживается `connections.query_backoff` (10m) и остаётся видимым как ошибка. HTTP-клиент не повторяет 5xx: 504 часто означает, что источник уже выполняет дорогой запрос, и немедленный повтор удваивает нагрузку.
   - Оценка через **Median** и **MAD** (Median Absolute Deviation): $\text{Modified Z} = \frac{x_{\text{cur}} - \text{median}}{1.4826 \cdot \text{MAD}}$.
   - **Минимальный порог шума (`MinFloor`)** + **Коэффициент всплеска (`Ratio = current / baseline`)** + специальный режим **Zero-to-Burst** (когда медиана равна 0, а текущее окно резко перешло порог событий).
2. **Деградация относительно собственного 24h профиля.**
   Для сервисов с низким абсолютным latency (например, норма p95 = 20ms, стало 600ms) сравнивается текущий p95 с `quantile_over_time(0.5, ...[1d:10m])`, с отсечкой по минимальному RPS (`> 0.05–0.1 req/s`).
3. **Обогащение первопричиной в момент обнаружения.**
   - Если `HelmRepository` или `HelmRelease` в `ready!="True"` — сразу подтягивается последняя ошибка из Loki `{cluster=..., namespace="flux-system", level="error"}` (вместо сухого «не Ready»).
   - Если в кластере отсутствует `gotk_resource_info`, но есть `kube_deployment_created{namespace="flux-system"}` — репортится слепая зона мониторинга (`kube-state-metrics` не скрейпится или устарели GVK в `customResourceState`).
4. **Кросс-сигнальная корреляция (`internal/correlator`).**
   Раздельные алерты, имеющие общую причину (например, недоступность `app-charts` -> сбой `HelmChart` / `HelmRelease`; или падение брокера Kafka -> `messaging_kafka_connect_errors_count_total`), сводятся в один `Incident` с ранжированием `RootCause` и `Impacted`.

### 3.4. Прикладной контракт наблюдения и shadow

`applications` включается явно; примеры задают `production/apps/api-gateway` и `notifier`, окно 10m, history retention 7d, shadow=true. Каждый target имеет собственные `min_count`, `for`, независимые timestamp-запросы телеметрии и точечные исключения по нормализованному типу с причиной.

Новый тип вызывает warning; известный ниже устойчивого порога — info. Частота события хранится в Evidence, Occurrences инцидента по-прежнему считает сканы. При непрерывном превышении абсолютного порога выдерживается `for`; неизвестный/пропущенный скан сбрасывает выдержку, но не доказывает восстановление.

Loki-запрос содержит точные cluster/namespace/service_name и регистронезависимый ERROR/FATAL/PANIC. Лимит+1 обнаруживает неполную выборку: для такого target возвращаются unknown и WatcherError, без частичных семейств и продвижения истории. Повреждённые Loki streams/timestamps и некорректные instant vector samples не превращаются в успешный пустой результат.

Независимые PromQL/MetricsQL-запросы возвращают Unix timestamp последнего наблюдения. Отсутствие, NaN/Inf, будущее или устаревание любого результата дают unknown. В MetricsQL timestamp снимается до сравнения: `timestamp(series) and (series > 0)`, чтобы implicit subquery не подменил время исходного ряда. Пример удостоверяет только доступность sampled instrumentation/реплики, не бизнес-успех и не полноту каждого лога.

Fingerprint исключает изменяемые идентификаторы, query strings, pod и trace_id. Диагностика реконструируется из ограниченных семантических полей; произвольное сообщение представлено непрозрачным хэшем. Сырые JSON/тела/query strings не отправляются и не сохраняются. Обычная regex-очистка остаётся best effort: PII, замаскированные под статический маршрут/имя класса, нельзя универсально распознать.

State v2 хранит `records` с независимыми delivery acknowledgements и `application_families` с hash/scope/timing. Legacy-map мигрирует при явном Save, сохраняя acknowledgements. Запись атомарная, файл 0600; неизвестные версии/повреждения останавливают работу, а не сбрасывают историю.

Shadow исключается из webhook, Telegram-push, Grafana annotations и LLM (в том числе `/ask`), оставаясь видимым в интерактивных отчётах. Неудавшаяся отправка нового типа сохраняет warning для повторной доставки, даже если детектор уже знает тип; baseline, ни разу не отправлявшийся в shadow, при переключении не рассылается автоматически. Push допускается после отдельной приёмки пилота; существующие Grafana-правила на shadow-этапе не отключаются.

### 3.5. Политика уведомлений основного контура

Цель — не тишина, а отделение новых отказов от известного состояния и планового обслуживания.

- **Cooldown — напоминание, а не новая авария.** Успешно доставленный активный инцидент повторяется не чаще `agent.cooldown` (по умолчанию 1h). Эскалация severity, новый инцидент и неудачная доставка не подавляются. Учащение напоминаний не является исправлением шума.
- **Группировка — только отображение.** Однотипные `Kustomization`/`HelmRelease` одного кластера показываются одним блоком с полным списком объектов. Каждый инцидент сохраняет собственный fingerprint, доставку и retry. Общий `lastApplied` не доказывает общий коммит; текст сообщения прямо говорит, что причина не установлена. `HelmRepository` и другие источники группируются отдельно, потому что это другой класс отказа.
- **Закреплённый деплой-борд.** Одно сообщение в Telegram редактируется на месте (`deployments.interval`, 2m) и закрепляется через `pinChatMessage`; message_id хранится в отдельном state-файле. Перед обновлением сверяется `getChat.pinned_message`: при снятом закрепе сообщение перепинивается, при удалении — пересоздаётся. В борд попадают только helm/deployment/pod/container-находки, с меткой `maintenance`; PVC, ноды, Kafka и MySQL остаются в сводке, но не в борде.
- **Maintenance отделён от инцидента.** Устаревшие чарты, несовпадение `pinned_charts` и GitOps-drift помечаются `Maintenance` и остаются в отчёте, но не уходят в push без `notify.include_maintenance: true`. Неготовые Flux-объекты, нехватка реплик и дисковые проблемы остаются аварийными.
- **Удержание для быстропроходящих условий.** `Pending`, нехватка реплик, CPU-throttling и Flux `Unknown` получают `HoldFor` из `degradation.sustain_for` / `helm.unknown_for`. Flux `ready=False` классифицируется по тексту ошибки из Loki: раскатка (`InProgress`) или отсутствие логов удерживается как warning `helm.not_ready_for`, явный отказ (`status: 'False'`, auth, connection, not found) остаётся мгновенным critical, а непрерывная неготовность дольше `helm.escalate_after` эскалируется в critical. Удержание накапливается только по успешным наблюдениям; неполный скан его прерывает, не закрывая инцидент. Подтверждённый critical не задерживается, а независимый warning под удерживаемой причиной не маскируется.
- **AI видит ровно то, что отправляется.** Анализ строится по pending-инцидентам конкретного получателя/топика, а не по всему активному набору; при совпадении набора результат переиспользуется. В system prompt зафиксировано разделение фактов и гипотез. Интерактивный `/check` сохраняет полный срез.
- **Проверки без ложного восстановления.** Реакция на изменение значения, pod или ревизии не считается новой аварией; исчезновение симптома закрывает инцидент только после успешного полного скана соответствующего watcher в выбранном кластере.

---

## 4. Детальная спецификация: Инфраструктурный мониторинг (Phase 1)

### 4.1. Актуальность Helm-чартов и GitOps (`internal/detect/infra/helm.go`)

1. **Upstream Freshness (HelmRepo & OCI Registry)**:
   - Парсинг `gotk_resource_info` для `HelmRepository` (`url`) и `HelmRelease` (`chart_name`, `chart_source_name`, `chart_source_namespace`, `revision`, `exported_namespace`, `name`).
   - Обнаруженные репозитории и ключи корреляции разделены по `cluster/namespace/name`; кластер фильтруется до discovery. GitOps `sourceRef.namespace` дополняет отсутствующие labels; неоднозначность источника возвращается как ошибка. Явные `helm.repositories` являются глобальными name-based overrides.
   - Дополнение политикой закреплённых версий (`pinned_charts`, например `kube-state-metrics` зафиксирован на совместимой с версией кластера версии).
   - Загрузка `index.yaml` из HTTP/HTTPS Helm-репозиториев и тегов из OCI-реестров (`GET /v2/<repo>/tags/list` с поддержкой Bearer-авторизации `WWW-Authenticate`), сравнение по SemVer 2.0 (игнорируя prerelease, разделяя `major`/`minor`/`patch`).
   - OCI-пагинация ограничена пятью страницами; наличие следующей страницы означает ошибку неполного каталога, а не успешное определение latest.
   - Проверка **использования разных версий одного чарта** между сервисами и между окружениями (`dev` vs `production`).
2. **Flux GitOps Health & Sync Drift**:
   - Проверка `ready != "True"` и `suspended == "true"` для `HelmRelease`, `HelmChart`, `HelmRepository`, `GitRepository`, `OCIRepository`, `Kustomization`.
   - Классификация `ready=False` по Loki-логам flux-system: transient (`InProgress`) → warning + `helm.not_ready_for`; explicit failure → critical; отсутствие логов → warning + hold; непрерывный `False` дольше `helm.escalate_after` → critical (in-memory `falseSince`, сброс при рестарте процесса).
   - Kustomization, ожидающая неготовые Flux-источники (парсинг `timeout waiting for: [Kind/ns/name status: '...']`), получает `AffectedByKey` источника и схлопывается коррелятором в его инцидент.
   - `helm.severity_overrides` (cluster + namespaces с `!`-исключениями + kinds → severity/hold_for) переклассифицирует неготовые объекты; первое совпадение wins, применяется последней и может понизить даже эскалированный critical.
   - Проверка расхождения ревизий: `HelmChart.revision != HelmRelease.revision`.
   - Опциональная сверка с GitOps-репозиторием: `gitops_repo_path` — ручной checkout без обновления; `gitops_repo_url` — управляемый клон в `gitops_repo_dir`, который перед каждым сканом обновляется `fetch` + `reset --hard` на `gitops_repo_ref`. Ошибка обновления — watcher error, а не «drift отсутствует». Установленная версия должна удовлетворять SemVer-ограничению Git (`4.0.x`, `~1.2`, `>=1.0 <2.0`); точные версии сравниваются семантически. Для `image.tag` сохраняется сравнение строк.
   - Проверка `workqueue_depth`, `controller_runtime_reconcile_errors_total` и отсутствия метрик (`kube_state_metrics` down / `gotk_resource_info` absent).

### 4.2. Деградация инфраструктуры и сервисов (`internal/detect/infra/degradation.go`)

1. **Узлы и Kubernetes**: `NotReady`, CPU usage > 85%, Mem available < 10%, Disk used > 85%, Conntrack > 80%, Pod `OOMKilled`, `CrashLoopBackOff`/`ImagePullBackOff`, `Pending`/`Unknown`, нехватка реплик Deployment, Container CPU throttling > 25%, PVC > 85%.
   - В `degradation.node_disk_ignore` задаются исключения `(instance, mountpoint_regex)` для `node_disk_high`.
   - В `connections.kafka_broker_hosts` задаётся соответствие `cluster -> host` для схлопывания шторма ошибок Kafka в корневую причину `kafka:<host>`.
   - В `releases.default_apps_namespace` задаётся namespace по умолчанию для манифестов в `apps/` без явного `metadata.namespace`.
   - В `openrouter.http_referer` настраивается заголовок `HTTP-Referer` для OpenRouter.
2. **Стек наблюдаемости и БД/Брокеры**: устойчивый `up == 0` (`max_over_time(up[degradation.sustain_for]) == 0`, по умолчанию 5m; одиночный неудачный скрап не алертит), нездоровые upstreams Caddy (`caddy_reverse_proxy_upstreams_healthy == 0`), ошибки `vm_promscrape_scrapes_failed_total`, Kafka `kafka_brokers < 1`, партиции без лидера, растущий `kafka_consumergroup_lag`, MySQL replication != 1, высокая утилизация `max_used_connections / max_connections`.
3. **Деградация сервисов (RED)**: gRPC `rpc_server_call_duration_seconds` error rate > 5%, p95 > 2s или > 3x от суточной медианы, HTTP/Caddy 5xx spike. При деградации сервиса вызываются enrichment-хуки Tempo (ошибочные/медленные трейсы) и Pyroscope (горячие функции CPU/goroutines).

### 4.3. Резкие вспышки ошибок соединений (`internal/detect/infra/connections.go`)

Многоуровневая проверка по `QueryRange` (baseline по умолчанию 1h vs окно 10m, оценка Median + MAD + BurstRatio + MinFloor; шаг масштабируется под `max_baseline_points`) и по логам Loki:

Сработавший сигнал проходит проверку живости: счётчики, из которых посчитан `rate()`, должны иметь сэмпл в `connections.liveness_window` (по умолчанию 2m), иначе находка отбрасывается. `rate()` экстраполирует последние сэмплы исчезнувшей серии до истечения staleness, поэтому всплеск на остановленном поде иначе продолжал бы «расти» после его удаления. При нулевой базовой медиане MAD z-score и ratio вырождаются в `value/(MinFloor*0.25)`; в summary они не печатаются.

1. **Ядро / Сеть / K8s**: `node_netstat_TcpExt_ListenDrops`, `ListenOverflows`, `TCPSynRetrans`, `TCPTimeouts`, `Tcp_OutRsts`, `Tcp_InErrs`, `TcpExt_TCPRcvQDrop`, `node_nf_conntrack_stat_drop`, `insert_failed`, `container_network_{receive,transmit}_{errors,packets_dropped}_total`.
2. **gRPC / RPC**: `rpc_client_call_duration_seconds_count{rpc_response_status_code=~"UNAVAILABLE|DEADLINE_EXCEEDED"}`, аналогично `rpc_server_*`.
3. **Kafka**: `messaging_kafka_connect_errors_count_total` — warning; `messaging_kafka_read_errors_count_total`/`write_errors_count_total` — только informational, не пейджат; `mailing_kafka_publish_errors_total`.
4. **БД и пулы соединений**: `db_pool_wait_count_total`, `db_sql_connection_wait_total`, `db_client_connections_timeouts`, `go_sql_wait_count_total`, `mysql_global_status_connection_errors_total`, `mysql_global_status_aborted_connects`.
   - Альтернативные имена wait-счётчика выбираются в порядке `db_sql_connection_wait_total` → `go_sql_wait_count_total` → `go_sql_connections_wait_count_total` для одинаковых labels без имени метрики. Разные labelsets и независимые timeout-счётчики суммируются.
   - Аддитивные счётчики объединяются после независимых `rate`, с восстановлением имени для корректного union: отсутствие одной метрики не убирает остальные, а одинаковые labels разных счётчиков не конфликтуют. Range-subquery для этого не используется.
5. **Влияние на Kafka-консьюмеров**: `kafkax_consumer_partition_stalled > 0` (партиция стоит на записи после ретраев) — critical; растущий `kafka_consumergroup_lag` — impact-сигнал со стороны брокера. Клиентские `read`/`write` errors informational: одиночная transient-ошибка не является инцидентом консьюмера.
6. **Proxy / Ingress / Scrape / SMTP**: `caddy_http_request_errors_total`, `caddy_http_request_duration_seconds_count{code=~"502|503|504"}`, `vm_promscrape_dial_errors_total`, `vm_http_conn_timeout_closed_conns_total`, `mailing_smtp_dial_errors_total`.
7. **Loki Log Burst**: `sum by (cluster, namespace, service_name) (count_over_time(... |~ "connection refused|connection reset|broken pipe|unexpected EOF|i/o timeout|Client.Timeout|context deadline exceeded|dial tcp|no such host|too many connections|pool exhausted|TLS handshake" [5m]))` с проверкой скачка относительно предыдущего часа и выводом реальных строк логов.

---

### 4.4. Доступ к боту и экспорт LLM-контекста

Команды бота разрешаются только через `allowed_chat_ids`, числовой `chat_id` либо явный `allow_all_chats`. Без такой политики запуск запрещён до обращения к Telegram. Четыре worker обслуживают ограниченную очередь из 16 команд; переполнение отклоняется, отмена отбрасывает очередь.

OpenRouter включается только через `openrouter.enabled: true` либо явный CLI-флаг `--openrouter-api-key`; API key из окружения не отменяет `enabled: false`.
По умолчанию `include_evidence_samples: false`: samples и их известные копии в текстовых полях исключаются до усечения контекста. При явном включении samples, а также остальной экспортируемый текст, проходят best-effort redaction распространённых credentials/PII. Это не гарантия полной анонимизации: чувствительную инфраструктуру следует подключать только к согласованному провайдеру или внутреннему endpoint.

Периодическая сводка `digest` идёт отдельным контуром: на каждый кластер из `digest.clusters` отправляется одно сообщение с инцидентами/проверками этого кластера и Loki-агрегатом `level=error` по тому же label. Отдельный opt-in `digest.include_log_samples` разрешает передать OpenRouter выборку текстов ошибок; это не отменяет best-effort redaction и не гарантирует полную анонимизацию. Первая сводка после старта отправляется через `digest.interval`, а не сразу: частые рестарты не должны множить тяжёлые Loki-агрегаты.

## 5. Дорожная карта развития (Phase 2 & Phase 3)

- **Phase 2 (Глубокое расследование и аудит Grafana)**:
  - `internal/investigators/traces`: автоматический критический путь по Tempo traceID, выявление каскадного источника (upstream vs downstream DB/gRPC/Kafka).
  - `internal/investigators/pyroscope`: автоматический diff флеймграфов (`process_cpu`, `goroutines`, `mutex:delay`, `inuse_space`) между окном до инцидента и окном деградации — выделение топ-функций с максимальным приростом.
  - `internal/detect/alerts`: аудит правил Grafana Alerting (зависшие `nodata`/`error` правила, неработающие выражения, дублирование).
- **Phase 3 (LLM-триаж и замкнутый цикл)**:
  - Интеграция с OpenRouter/LLM (поддерживая `OpenRouter-REST`) для формирования краткого postmortem/гипотезы на основе собранных фактов (без галлюцинаций — только по `Evidence`).
  - Публикация аннотаций на дашбордах Grafana в моменты вспышек/деградаций и интерактивные отчёты в Telegram (`tgproxy`).
