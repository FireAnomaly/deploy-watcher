# Endministator

Агент мониторинга и диагностики инфраструктуры поверх Grafana, VictoriaMetrics/Prometheus, Loki, Tempo, Pyroscope и Flux/Helm.

Подробная архитектура: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Документация

| Документ | О чём |
|---|---|
| [`docs/HOW_IT_WORKS.md`](docs/HOW_IT_WORKS.md) | Как устроен конвейер, режимы запуска, детекторы, трекер релизов, борд и дайджесты |
| [`docs/INTEGRATIONS.md`](docs/INTEGRATIONS.md) | Как подключать Grafana, VM/Prometheus, Loki, Tempo, Pyroscope, GitOps, Helm/OCI, OpenRouter, Telegram, `tgproxy` и Webhook |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | Архитектурная схема, модель данных и правила детекции |
| [`docs/PROVIDERS_DESIGN.md`](docs/PROVIDERS_DESIGN.md) | Проект прослойки провайдеров/адаптеров и реестра внешних драйверов (Proposed) |

## Реализовано сейчас

1. **Актуальность Helm-чартов и GitOps (`helm`)**:
   - Анализ `gotk_resource_info` (HelmRelease, HelmChart, HelmRepository, GitRepository, OCIRepository, Kustomization).
   - Проверка свежих версий чартов в upstream Helm `index.yaml` и OCI-реестрах (`/v2/.../tags/list` с Bearer auth), с учётом закреплённых версий (`pinned_charts`, например `kube-state-metrics`).
   - Консолидация общих чартов (например, общий чарт `service` у десятков сервисов).
   - Проверка слепых зон (`flux` работает, но нет `gotk_resource_info`), `workqueue_depth`, расхождений `dev` vs `production` и сверка с локальным GitOps-репозиторием (`--gitops-dir`).
   - Обнаруженные источники разделены по `cluster/namespace/name`; `chart_source_namespace` или GitOps `sourceRef.namespace` разрешает межпространственные ссылки. Неоднозначный источник даёт ошибку, а не случайный выбор.
   - GitOps-версии сравниваются как SemVer-ограничения (`4.0.x`, `~1.2`, `>=1.0 <2.0`). Неполный OCI-каталог после пяти страниц считается ошибкой.
   - Сверка GitOps идёт с checkout: ручной `helm.gitops_repo_path` агент не обновляет; управляемый клон (`helm.gitops_repo_url` + `gitops_repo_dir`, по умолчанию `~/.cache/endministator/gitops`, + `gitops_repo_ref`) агент клонирует сам и **перед каждым сканом** делает `fetch` и `reset --hard` на выбранный ref. Ошибка sync возвращается как watcher error, и drift в этом проходе не заявляется.
   - Автоматическое обогащение неготовых Flux-ресурсов ошибками из Loki (`namespace="flux-system"`).
   - Классификация неготовности по тексту ошибки: `ready=False` с `InProgress`/раскаткой или без логов уходит как warning с удержанием `helm.not_ready_for` (по умолчанию 10m), явные ошибки (`401/403`, `connection refused`, `not found`, `status: 'False'`) — critical сразу; непрерывная неготовность дольше `helm.escalate_after` (по умолчанию 30m) эскалируется в critical.
   - Kustomization, чей health check лишь ждёт неготовые Flux-источники (`timeout waiting for: [HelmRepository/...]`), коррелируется под инцидент источника, а не шлёт отдельный critical.
   - `helm.severity_overrides` переклассифицирует неготовые объекты по кластеру/namespace/kind (например, dev вне namespace `apps` → warning с `hold_for`).
2. **Деградация инфраструктуры и сервисов (`degradation`)**:
   - Узлы (`NotReady`, CPU, Memory, Disk с настраиваемыми исключениями `degradation.node_disk_ignore`, Conntrack), поды (`OOMKilled`, `CrashLoopBackOff`/`ImagePullBackOff`, `Pending`, нехватка реплик, CPU throttling, PVC).
   - Стек мониторинга, Caddy upstreams, Kafka (брокеры, лидеры партиций, растущий лаг, `kafkax_consumer_partition_stalled > 0` — партиция стоит на битой записи), MySQL (доступность, репликация). Недоступность scrape target (`up=0`) требуется непрерывно `degradation.sustain_for` (5m): один неудачный скрап не поднимает critical.
   - RED-деградация сервисов (gRPC error rate, p95 > threshold или > 3x от суточной медианы, HTTP 5xx) с обогащением трейсами Tempo и горячими функциями Pyroscope.
3. **Резкие вспышки ошибок соединений (`connections`)**:
   - Статистический анализ временных рядов (`QueryRange`: настраиваемый baseline по умолчанию 1h vs окно 10m через Median + MAD Modified Z-score, ratio и zero-to-burst, подавляющий постоянный фоновый шум вроде ровных `0.2 pkt/s` дропов Calico). Стоимость запросов ограничена `connections.max_baseline_points` (по умолчанию 60 шагов на сигнал): широкое окно автоматически опрашивается более крупным шагом, чтобы не перегружать VictoriaMetrics. Сигнал, чей range-запрос упал, пропускается на `connections.query_backoff` (10m); HTTP-клиент не повторяет 5xx, чтобы не дублировать уже выполняющийся тяжёлый запрос.
   - Ядро/сеть (`ListenDrops`, `ListenOverflows`, `TCPSynRetrans`, `TCPTimeouts`, `Tcp_OutRsts`, `Tcp_InErrs`, `conntrack`, дропы контейнеров), gRPC (`UNAVAILABLE`/`DEADLINE_EXCEEDED`), Kafka (`connect` errors; `read`/`write` errors остаются info-сигналом и не пейджат), пулы БД (`db_pool_wait_count_total`, `db_sql_connection_wait_total`, `go_sql_wait_count_total`, `mysql` aborted/connection errors), Caddy 502–504, `vm_promscrape` dial errors, SMTP dial errors.
   - Атрибуция всплесков: серии без label `cluster` пропускаются (нечем подтвердить workload), в текст находки добавляются `namespace`/`pod`/`instance`/`host` серии — один и тот же `job` живёт в нескольких кластерах (dev/staging/production), поэтому kafka/gRPC сигналы агрегируются по поду (`instance`).
   - Корневая причина `kafka:<host>` приписывается только шторму из ≥3 сервисов в кластере, для которого задан `connections.kafka_broker_hosts` (и сливается с брокерной находкой degradation); одиночный клиентский всплеск остаётся самостоятельным инцидентом без отсылки к брокеру.
   - Вспышки connection-ошибок в логах Loki с выводом реальных строк.
4. **Корреляция инцидентов, дедупликация и оповещения**:
   - Группировка симптомов под первопричину при достоверной идентификации источника. Ошибки соединений в логах без namespace/name источника не привязываются к произвольному HelmRepository.
   - Cooldown отсчитывается от успешной доставки отдельно для webhook, Telegram-топиков и Grafana annotations. Ошибка доставки повторяется на следующем скане, не подавляя другие каналы. Неизменившаяся активная авария напоминается не чаще cooldown (по умолчанию 1h); это намеренное напоминание, а не новая авария.
   - Всплеск однотипных Flux-объектов (`Kustomization`, `HelmRelease`) в одном кластере отправляется одним сообщением с полным перечнем объектов и их `ready`. Совпадение `lastApplied` не выдаётся за общую причину или плохой коммит.
   - Плановые находки (устаревшие чарты, расхождение `pinned_charts`, GitOps-drift) по умолчанию видны только в отчёте; push включается явно через `notify.include_maintenance: true`. Неготовность Flux и другие отказы обслуживания остаются аварийными.
   - Кратковременные `Pending`, нехватка реплик, CPU-throttling и Flux `Unknown` должны наблюдаться непрерывно `degradation.sustain_for` / `helm.unknown_for`; critical и подтверждённые отказы не задерживаются. Неполный скан прерывает накопление удержания.
   - Подтверждённое восстановление завершает инцидент; повторная авария и повторная эскалация уведомляются сразу. Неполный скан не доказывает восстановление.
5. **OpenRouter AI Root Cause Analysis (`openrouter`)**:
   - Интеграция через официальный `github.com/OpenRouterTeam/go-sdk`.
   - Настраиваемый `base_url` (по умолчанию `https://openrouter.ai/api/v1` или локальный/внутренний прокси).
   - Дефолтная модель: `openrouter/free` (бесплатный роутер OpenRouter; можно переключить на `deepseek/deepseek-v4-flash` или любую другую модель через `--openrouter-model`).
   - Явное включение через `openrouter.enabled: true` или `--openrouter-api-key`. Наличие `OPENROUTER_API_KEY` само по себе не переопределяет `enabled: false`.
   - По умолчанию `Evidence.Samples` и их известные копии в сводках не передаются модели. Экспорт требует `openrouter.include_evidence_samples: true`; для текстов ошибок Loki в периодической сводке есть отдельный opt-in `digest.include_log_samples`. Перед отправкой контекст очищается от распространённых credentials/PII. Regex-очистка не гарантирует удаления всех чувствительных данных: проверяйте политику провайдера и содержимое экспортируемого контекста.
   - При распознавании телефонов требуются международный префикс `+` или скобки вокруг кода: даты, timestamps и обычные числовые идентификаторы не удаляются как номера телефонов.
   - Анализ выполняется только по инцидентам, реально ожидающим отправки в конкретный получатель; для разных Telegram-топиков контекст не смешивается. В отчёте по команде остаётся полный срез.
   - Автоматический анализ сформированных инцидентов (`warning`/`critical`) даёт гипотезу RCA, а не гарантированно установленную причину. Модель обязана отделять наблюдаемые факты от гипотез: общая ревизия Flux не доказывает плохой коммит, а имя ресурса `auth` не доказывает сбой авторизации.
   - Заголовок `HTTP-Referer` для OpenRouter настраивается через `openrouter.http_referer`.
6. **Telegram-бот и push-уведомления (`telegram`)**:
   - Прямой Bot API (с поддержкой кастомного `api_url` / `TELEGRAM_API_URL`) и совместимость с `tgproxy` (`POST /alert`, `X-BOT-TOKEN`, `X-CHAT-ID`, `X-THREAD-ID`).
   - Маршрутизация push-уведомлений по топикам супергруппы (`thread_ids`: `helm` → `101`, `degradation` → `102`, `connection` → `103`) с HTML-разбивкой по видимым символам (≤ 3800 UTF-16) и лимиту сущностей Telegram.
   - Дайджесты отправляются одним rich-сообщением (`sendRichMessage`, до 32768 символов, `telegram.rich_messages: true` по умолчанию) вместо нарезки на «продолжение N/M»; если Bot API метод не знает (404) или tgproxy — автоматический откат на классический chunked `sendMessage`.
   - Деплой-борд (`deployments`, по умолчанию выключен): одно **закреплённое** сообщение, которое редактируется на месте каждые `deployments.interval` (2m). Показывает только helm/deployment/pod/container-находки по кластерам, с метками `maintenance`; message_id хранится в `deployments.state_file`; перед обновлением борд проверяет `getChat.pinned_message`, при снятом закрепе перепинивает существующее сообщение, а удалённое — пересоздаёт и закрепляет заново. PVC, ноды, Kafka и MySQL в борд не входят.
   - Периодическая сводка (`digest`, по умолчанию выключена): раз в `digest.interval` (1h) отправляет **отдельное rich-сообщение на каждый кластер** из `digest.clusters` (по умолчанию `agent.clusters`, то есть production и dev раздельно). В сообщение входят только инциденты/проверки этого кластера, агрегат `level=error` из Loki по тому же кластеру за `digest.lookback`, топ namespace/service и кнопки ack/silence. При включённом OpenRouter добавляется AI-разбор; `digest.include_log_samples: true` показывает в сообщении последние строки ошибок и передаёт их модели (best-effort redaction). Сбой Loki отображается как неизвестность, а не как отсутствие ошибок; первая сводка уходит через один интервал после старта (частые рестарты не множат тяжёлые Loki-запросы).
   - Inline-кнопки под каждым алертом (в watch-контуре бота): `✅ Ack` выключает напоминания до эскалации/повторения инцидента, `🔕 1ч/4ч/24ч` глушит его до срока независимо от эскалации; состояние хранится в state-файле (`acked_revision`, `silenced_until`), нажатая строка кнопок удаляется из сообщения. Callback'и принимаются только из разрешённых чатов.
   - Интерактивный бот (`bot`): `/check`, `/helm`, `/degradation`, `/connections`, `/applications`, `/status`, `/releases`, `/ask <вопрос>` (через OpenRouter по живому срезу) + опциональный фоновый `watch` (`--watch`).
   - Команды доступны только разрешённым чатам: нужен `allowed_chat_ids`, числовой `chat_id` либо явный `allow_all_chats: true`. Без политики доступа бот отказывается запускаться.
   - Четыре обработчика и очередь из 16 команд; переполнение получает отказ, при остановке очередь не выполняется.
7. **Прикладные ошибки (`applications`)**:
   - Явный список `cluster/namespace/service`; ERROR/FATAL/PANIC в Loki без учёта регистра, без фильтра по слову `error` и без общего исключения `context`.
   - Устойчивые семейства ошибок: метод, нормализованный маршрут, статус/класс; query strings, pod, trace_id, timestamps и переменные ID не входят в fingerprint. Сырые сообщения/тела запросов не экспортируются: диагностика строится из ограниченного набора полей или непрозрачного хэша.
   - Новый тип — warning; известный — warning после `min_count` в окне и выдержки `for`, иначе info. Порог работает и для постоянной ошибки без всплеска. Исключения — точный `error_type` внутри одного сервиса с обязательной причиной.
   - `checks` в JSON и отчётах явно показывают `healthy/firing/unknown` и `shadow`. Пустая выборка ошибок считается здоровой только при выполнении независимого контракта телеметрии. Потеря источника/неполная выборка не закрывает инцидент.
   - По умолчанию проверка выключена; оба примера конфигурации включают shadow-пилот `api-gateway` и `notifier`. Shadow не отправляет находки/ошибки проверки в push, annotations или LLM, включая `/ask`; интерактивный `/applications` показывает их пользователю.
8. **Настройка GitOps и новых параметров**:
   - `degradation.node_disk_ignore` — список исключений `(instance, mountpoint_regex)` из проверок заполнения дисков.
   - `connections.kafka_broker_hosts` — карта `cluster -> broker host` для схлопывания штормов Kafka в `kafka:<host>`.
   - `releases.default_apps_namespace` — namespace по умолчанию для манифестов в `apps/` без `metadata.namespace` (по умолчанию `"default"`).
   - `openrouter.http_referer` — значение заголовка `HTTP-Referer` для OpenRouter.


## Запуск

```bash
cd endministator
cp config.example.yaml config.yaml
export GRAFANA_TOKEN="glsa_..."

# Однократная проверка всей инфраструктуры
go run ./cmd/endministator check --config config.yaml --format text

# Точечные проверки
go run ./cmd/endministator helm --config config.yaml --gitops-dir ../gitops
go run ./cmd/endministator degradation --config config.yaml
go run ./cmd/endministator connections --config config.yaml
go run ./cmd/endministator applications --config config.example.yaml --format text
go run ./cmd/endministator releases --config config.yaml

# Непрерывный режим
go run ./cmd/endministator watch --config config.yaml --interval 2m
```

# Запуск с OpenRouter AI анализом инцидентов:
```bash
# В config.yaml явно задайте openrouter.enabled: true
export OPENROUTER_API_KEY="sk-or-v1-..."
go run ./cmd/endministator check --config config.yaml --openrouter-model "openrouter/free"

# С указанием кастомного base-url:
go run ./cmd/endministator check --config config.yaml --openrouter-base-url "https://my-proxy/v1"

# Запуск Telegram-бота (команды + фоновый мониторинг с уведомлениями в чат):
export TELEGRAM_BOT_TOKEN="123456:ABC..."
export TELEGRAM_CHAT_ID="-100..."
go run ./cmd/endministator bot --config config.yaml --watch

# Или разовый прогон с отправкой алертов в Telegram / tgproxy:
go run ./cmd/endministator check --config config.yaml --notify
```

## Результат проверки и доставка

Ошибки источников создают инцидент категории `observability`; пустой результат при ошибке не означает исправную инфраструктуру.
Коды завершения однократных команд:

| Код | Значение |
|---|---|
| `0` | Проверка завершена без ошибок и находок выше выбранного `--fail-on` |
| `1` | Warning при `--fail-on warning` |
| `2` | Critical при соответствующем `--fail-on`, либо ошибка конфигурации/запуска |
| `3` | Ошибка сбора, анализа, доставки или сохранения состояния — даже при `--fail-on none` |

Подтверждения доставки и история семейств сохраняются в `agent.state_file`; ошибка чтения состояния останавливает запуск. При включённом `applications` даже разовая команда без `--notify` сохраняет историю. Формат v2 содержит `version`, `records`, `application_families`; legacy-map мигрирует при сохранении без потери имеющихся подтверждений. Действительно старые записи без подтверждений по получателям доставляются повторно.
Доставка не exactly-once: сбой между отправкой и сохранением либо частичная отправка многочастного сообщения может привести к дублю.
Не запускайте несколько экземпляров с одним файлом состояния.

## Прикладной shadow-пилот

Скопируйте секцию `applications` из примера в свой конфиг, сохранив `shadow: true`. У `telemetry[].query` результат — Unix timestamp последнего наблюдения, а не значение счётчика. Проверяются все возвращённые значения: отсутствие, NaN/Inf, будущее или превышение `max_age` дают `unknown`.

Для VictoriaMetrics сохраняйте timestamp исходного ряда: `timestamp(up{job="loki"}) and (up{job="loki"} == 1)`, не `timestamp(up{job="loki"} == 1)` — implicit subquery может изменить временную семантику. Пример проверяет sampled pipeline/receiver и наличие доступной реплики, но не гарантирует end-to-end доставку каждого лога или обработку бизнес-операций. Обычная тишина сервиса и ленивые счётчики не являются heartbeat.

`max_entries` ограничен 4999; запрос берёт ещё одну запись для обнаружения переполнения. Переполненное окно — `unknown`, без частичных семейств и без продвижения истории. Для replay уменьшайте окно. Выдержка порога сбрасывается после неполного скана, снижения счётчика или разрыва между наблюдениями более двух интервалов сканирования.

Сканы нескольких Engine в одном процессе при включённом пилоте сериализуют сохранение и перечитывают состояние; несколько процессов с общим state-файлом не поддерживаются. Неудачная доставка нового типа остаётся доступной для повторной отправки даже после того, как тип стал известным. Переключение из shadow само по себе не рассылает накопленный baseline.

До включения push нужны 72 часа shadow, разбор ложных срабатываний, проверка доставки в согласованный Telegram chat ID без топика и устранение дублей с Grafana. Порог в примере предварительный, не production SLO.

## Тесты

```bash
go test ./...
```
