[English](README.md) | [Русский](README.ru.md)

# deploy-watcher (`endministator`)

Автономный агент мониторинга (CLI + демон + Telegram-бот) на Go для Kubernetes, Flux GitOps и стека наблюдаемости Grafana (VictoriaMetrics/Prometheus, Loki, Tempo, Pyroscope). Предназначен для SRE, платформенных и бэкенд-инженеров: коррелирует инфраструктурные сбои, проверяет GitOps-дрифт и регрессии после деплоев и маршрутизирует уведомления с явным отображением недоступности данных вместо ложного «всё ок».

> **Примечание по имени:** Go-модуль и репозиторий называются `deploy-watcher`, а бинарник, каталог точки входа (`cmd/endministator`) и файл состояния по умолчанию (`.endministator-state.json`) сейчас используют имя `endministator`.

---

## Документация

| Документ | О чём |
|---|---|
| [`docs/HOW_IT_WORKS.ru.md`](docs/HOW_IT_WORKS.ru.md) | Режимы запуска, конвейер `Engine.RunOnce`, детекторы, трекер релизов, борд и дайджесты |
| [`docs/INTEGRATIONS.ru.md`](docs/INTEGRATIONS.ru.md) | Подключение Grafana, хранилищ телеметрии, GitOps, Helm/OCI, OpenRouter, Telegram, `tgproxy` и webhook |
| [`docs/ARCHITECTURE.ru.md`](docs/ARCHITECTURE.ru.md) | Архитектурная схема, модель данных и правила детекции |
| [`docs/PROVIDERS_DESIGN.ru.md`](docs/PROVIDERS_DESIGN.ru.md) | Проект прослойки провайдеров/адаптеров и реестра внешних драйверов (пока не реализован) |

---

## Ключевые возможности

Подтверждены текущим кодом и [`config.example.yaml`](config.example.yaml):

- **Мониторинг Helm и Flux GitOps** (`internal/detect/infra/helm.go`):
  - Читает `gotk_resource_info` для `HelmRelease`, `HelmChart`, `HelmRepository`, `GitRepository`, `OCIRepository` и `Kustomization`.
  - Обогащает `ready=False` логами Loki из `namespace="flux-system"`: раскатка (`InProgress`) или отсутствие логов удерживаются как `warning` на `helm.not_ready_for`, явные ошибки сразу уходят как `critical`, длительная неготовность эскалируется через `helm.escalate_after`, а `Unknown` ждёт `helm.unknown_for`.
  - Поддерживает `helm.severity_overrides` (первое совпадение по `cluster`, `namespaces` с `!exclude` и `kinds`), проверки `workqueue_depth` и слепых зон, сравнение версий между кластерами (`compare_clusters`) и `pinned_charts`.
  - Проверяет свежие версии чартов через Helm `index.yaml` и OCI `/v2/<repo>/tags/list` (Bearer auth, лимит 5 страниц пагинации).
  - Сверяет GitOps-дрифт с локальным checkout (`helm.gitops_repo_path`) или управляемым клоном (`helm.gitops_repo_url`, обновляется через `fetch --prune` + `reset --hard` или `pull --ff-only` перед каждым сканом).
- **Деградация инфраструктуры и сервисов** (`internal/detect/infra/degradation.go`):
  - Узлы (`NotReady`, CPU, memory, disk с настраиваемыми исключениями `degradation.node_disk_ignore`, conntrack), поды/workload (`OOMKilled`, `CrashLoopBackOff`/`ImagePullBackOff`/`CreateContainer*`, `Pending`/`Unknown`, нехватка реплик Deployment, CPU throttling, PVC).
  - Цели скрейпа (`max_over_time(up[<sustain_for>]) == 0`), Caddy upstreams, Kafka (брокеры, партиции без лидера, растущий lag, `kafkax_consumer_partition_stalled`), MySQL (доступность и репликация).
  - RED-проверки gRPC error rate / p95 (абсолютный порог или кратность к 24h-медиане) и HTTP 5xx с обогащением трейсами Tempo и профилями Pyroscope.
  - Гранулярная маршрутизация правил через `degradation.default_rule_mode` и `degradation.rule_modes` (`realtime` | `digest` | `off`).
- **Детекция всплесков ошибок соединений** (`internal/detect/infra/connections.go`, `internal/anomaly`):
  - Median + MAD Modified Z-score, ratio, min floor и zero-to-burst по `QueryRange` для TCP/netstat/conntrack/дропов контейнеров, gRPC `UNAVAILABLE`/`DEADLINE_EXCEEDED`, Kafka, пулов БД/SQL/MySQL, Caddy 502–504, ошибок скрейпа VictoriaMetrics и SMTP.
  - Ограничения стоимости и корректности: `max_baseline_points`, `query_backoff`, отказ от ретраев HTTP `5xx` и `liveness_window` против экстраполяции `rate()` на удалённых сериях.
  - Пропускает серии без label `cluster`, добавляет атрибуцию workload, схлопывает штормы Kafka (≥3 сервисов) в `kafka:<host>` через `connections.kafka_broker_hosts`, ищет всплески connection-ошибок в Loki по `connections.loki_namespaces`, поддерживает режим `enrichment`.
- **Opt-in мониторинг прикладных ошибок** (`internal/detect/applications`):
  - Явные цели `(cluster, namespace, service)` и регистронезависимые запросы `ERROR|FATAL|PANIC` в Loki (проверка усечения `max_entries + 1`).
  - Группировка в устойчивые семейства ошибок (метод, нормализованный маршрут, статус/класс) с best-effort redaction без сохранения сырых тел и переменных ID.
  - Требует независимых timestamp-контрактов телеметрии (`telemetry[].query`): при отсутствии/устаревании/невалидности возвращается `unknown`, а не `healthy`.
  - По умолчанию работает в `shadow: true` (виден в отчётах и `/applications`, исключён из push, аннотаций Grafana и LLM).
- **Трекер GitOps-релизов и PostPushDiff** (`internal/releases`):
  - Отслеживает новые коммиты (`apps/`, `infrastructure/`, `clusters/`), подставляет `releases.default_apps_namespace` при отсутствии `metadata.namespace` в `apps/` и читает опциональные трейлеры `Flux-Env`, `Triggered-By`, `Source`.
  - Проверяет применение через `gotk_resource_info` и `git merge-base --is-ancestor`, отправляя карточку при превышении `releases.apply_timeout`.
  - Сравнивает baseline и post окна в точках `fast_check_at` и `full_check_at` (рестарты/OOM/waiting, семейства ошибок Loki, gRPC error rate/p95, рост памяти, трейсы Tempo, top-функции Pyroscope и connection enrichment).
- **Корреляция, state v2 и доставка** (`internal/correlator`, `internal/engine`, `internal/notify`, `internal/board`, `internal/digest`, `internal/bot`):
  - Группировка по первопричине (`RootCauseKey` / `AffectedByKey`), защита от ложного восстановления при ошибках источников (`observability`-инциденты), атомарный state-файл `0600` (`version`, `records`, `application_families`) и раздельный cooldown по получателям.
  - Вывод в stdout (`text`/`markdown`/`json`), аннотации Grafana, webhook, Telegram Bot API (маршрутизация по `thread_ids`, `sendRichMessage` с откатом на нарезанный HTML, команды бота, inline-кнопки `ack`/`1h`/`4h`/`24h`, закреплённый деплой-борд, почасовой дайджест по кластерам, еженедельный дайджест Helm/OCI) и `tgproxy`.
  - Бот отказывается запускаться без политики доступа (`allowed_chat_ids`, числовой `chat_id` или явный `allow_all_chats: true`).
- **Opt-in AI-анализ OpenRouter** (`internal/clients/openrouter.go`):
  - Включается только явно (`openrouter.enabled: true` или `--openrouter-api-key`); наличие `OPENROUTER_API_KEY` само по себе интеграцию не включает.
  - Поддерживает кастомные `base_url`, `model` и `http_referer`.
  - Анализирует только ожидающий отправки срез инцидентов конкретного получателя; образцы телеметрии/логов требуют отдельного opt-in (`openrouter.include_evidence_samples` / `digest.include_log_samples`) и проходят best-effort regex-redaction.

---

## Быстрый старт

### Зависимости

- Go `1.26.10` (из [`go.mod`](go.mod)).
- `git` (нужен для `helm.gitops_repo_url` и `releases.enabled: true`).
- `ssh` (если GitOps-репозиторий клонируется по SSH).
- Доступный URL Grafana (`grafana.url`) или прямой URL VictoriaMetrics/Prometheus (`direct.victoriametrics_url`).

### Установка и запуск

```bash
git clone https://github.com/FireAnomaly/deploy-watcher.git
cd deploy-watcher
cp config.example.yaml config.yaml
export GRAFANA_TOKEN="glsa_..."

# Сборка бинарника
go build -o endministator ./cmd/endministator

# Однократная проверка всех включённых детекторов
./endministator check --config config.yaml --format text
```

Либо запуск без предварительной сборки:

```bash
go run ./cmd/endministator check --config config.yaml --format text
```

В репозитории нет `Makefile`, `Taskfile`, `Dockerfile` и CI-конфигов (`[TODO]`).

---

## Конфигурация

Скопируйте [`config.example.yaml`](config.example.yaml) в `config.yaml`. При загрузке через `config.Load` в YAML раскрываются подстановки `${VAR}` и `${VAR:-default}`.

Приоритет источников: **CLI-флаги → переменные окружения → YAML-файл → встроенные значения по умолчанию**. Секретные поля из env заполняются только если соответствующее поле в YAML пусто.

### Переменные окружения

| Переменная | Поле конфига | Примечание |
|---|---|---|
| `GRAFANA_URL` | `grafana.url` | Переопределяет YAML, если не пуста |
| `GRAFANA_TOKEN` | `grafana.token` | Применяется только если в YAML пусто |
| `VICTORIAMETRICS_URL` | `direct.victoriametrics_url` | Прямой доступ к метрикам без Grafana proxy |
| `LOKI_URL` | `direct.loki_url` | Прямой доступ к логам без Grafana proxy |
| `TEMPO_URL` | `direct.tempo_url` | Прямой доступ к трейсам без Grafana proxy |
| `PYROSCOPE_URL` | `direct.pyroscope_url` | Прямой доступ к профилям без Grafana proxy |
| `OPENROUTER_API_KEY` | `openrouter.api_key` | **Не** включает OpenRouter без `enabled: true` |
| `OPENROUTER_BASE_URL` | `openrouter.base_url` | Кастомный OpenRouter-совместимый endpoint |
| `OPENROUTER_MODEL` | `openrouter.model` | Идентификатор модели |
| `TELEGRAM_BOT_TOKEN` | `telegram.bot_token` | Применяется только если в YAML пусто |
| `TELEGRAM_API_URL` | `telegram.api_url` | Кастомный URL Bot API |
| `TELEGRAM_CHAT_ID` | `telegram.chat_id` | Применяется только если в YAML пусто |
| `TELEGRAM_THREAD_ID` | `telegram.thread_id` | Применяется только если в YAML пусто |
| `TGPROXY_URL` | `telegram.tgproxy_url` | Опциональный URL HTTP alert relay |
| `GIT_SSH_COMMAND` | — | Используется в `internal/clients/gitops.go`; по умолчанию `ssh -o BatchMode=yes` |
| `OCI_REGISTRY_USER` / `OCI_REGISTRY_PASSWORD` | `helm.repositories[].username/password` | Подставляются через `${...}` в [`config.example.yaml`](config.example.yaml) |
| `ENDMINISTATOR_WEBHOOK_URL` | `notify.webhook_url` | Подставляется через `${...}` в [`config.example.yaml`](config.example.yaml) |
| `CONNECTIONS_COST_URL` | — | Только для ручного теста `TestConnectionQueryCost` |

### Основные значения по умолчанию

Из [`internal/config/config.go`](internal/config/config.go) и [`internal/config/applications.go`](internal/config/applications.go):

| Поле | По умолчанию |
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
| `applications.window` / `max_entries` / `history_retention` | `10m` / `1000` (макс. `4999`) / `168h` |
| `releases.enabled` / `default_apps_namespace` | `false` / `"default"` |
| `digest.enabled` / `interval` / `lookback` | `false` / `1h` / `1h` |
| `deployments.enabled` / `interval` / `max_items` | `false` / `2m` / `20` |
| `notify.stdout_format` / `include_maintenance` | `"text"` / `false` |
| `openrouter.enabled` / `base_url` / `model` | `false` / `https://openrouter.ai/api/v1` / `openrouter/free` |
| `openrouter.http_referer` | `https://github.com/FireAnomaly/deploy-watcher` |
| `telegram.enabled` / `api_url` / `rich_messages` | `false` / `https://api.telegram.org` / `true` |

Подробное описание подключений, протоколов и ожидаемых метрик: [`docs/INTEGRATIONS.ru.md`](docs/INTEGRATIONS.ru.md).

---

## Структура проекта

```text
.
├── cmd/endministator/        # Точка входа CLI (команды, флаги, коды завершения)
├── config.example.yaml       # Полный пример YAML-конфигурации с комментариями
├── docs/
│   ├── ARCHITECTURE.md       # Архитектурная схема, модель данных и правила детекции
│   ├── HOW_IT_WORKS.md       # Конвейер, детекторы, трекер релизов, борд и дайджесты
│   ├── INTEGRATIONS.md       # Подключение и HTTP/Git-контракты внешних систем
│   └── PROVIDERS_DESIGN.md   # Проект слоя провайдеров/адаптеров и реестра драйверов
├── internal/
│   ├── anomaly/              # Статистический детектор всплесков (Median/MAD Z-score)
│   ├── board/                # Закреплённый Telegram-борд деплоев
│   ├── bot/                  # Интерактивный Telegram-бот, allowlist, ack/silence callback'и
│   ├── clients/              # HTTP, Grafana, Prometheus/VM, Loki, Tempo, Pyroscope, Helm/OCI, GitOps, OpenRouter, Telegram
│   ├── config/               # Загрузка YAML, env-подстановки, дефолты и валидация
│   ├── correlator/           # Группировка по первопричине и state v2
│   ├── detect/               # Абстракции Detector/Scanner и Arsenal
│   │   ├── applications/     # Opt-in детектор прикладных ошибок и парсер семейств
│   │   └── infra/            # Детекторы Helm/Flux, degradation и connections
│   ├── digest/               # Почасовой дайджест по кластерам и еженедельный Helm/OCI дайджест
│   ├── engine/               # Цикл наблюдения, BuildArsenal, cooldown, доставка, OpenRouter
│   ├── model/                # Типы Finding, Incident, Report, CheckStatus, WatcherError
│   ├── notify/               # Рендереры text/markdown/json/Telegram HTML и webhook
│   ├── releases/             # Извлечение GitOps-релизов, трекинг применения, PostPushDiff
│   └── semver/               # Парсинг SemVer и сравнение ограничений
├── go.mod
└── go.sum
```

---

## Примеры использования

### Команды CLI

```bash
# Все включённые проверки
./endministator check --config config.yaml --format json --fail-on warning

# Точечные проверки
./endministator helm --config config.yaml --gitops-dir ../gitops --no-upstream
./endministator degradation --config config.yaml --clusters production,dev
./endministator connections --config config.yaml
./endministator applications --config config.example.yaml --format text

# Один шаг трекера GitOps-релизов
./endministator releases --config config.yaml

# Непрерывный режим с доставкой уведомлений
./endministator watch --config config.yaml --interval 2m --verbose

# Интерактивный Telegram-бот (с фоновым циклом проверок)
./endministator bot --config config.yaml --watch

# Однократный прогон с отправкой в webhook / Telegram / Grafana annotations
./endministator check --config config.yaml --notify

# Проверка с явным включением OpenRouter через флаг
./endministator check --config config.yaml \
  --openrouter-api-key "$OPENROUTER_API_KEY" \
  --openrouter-base-url "https://openrouter.ai/api/v1" \
  --openrouter-model "openrouter/free"

# Версия
./endministator version
```

Дополнительные флаги из [`cmd/endministator/main.go`](cmd/endministator/main.go): `--tg-token`, `--tg-api-url`, `--tg-chat-id`, `--tg-thread-id`, `--tgproxy-url`.

Коды завершения однократных команд:
- `0` — нет ошибок и находок уровня `--fail-on` и выше.
- `1` — есть `warning` при `--fail-on warning`.
- `2` — есть `critical` (при `--fail-on critical` или `warning`), либо ошибка конфигурации/CLI/инициализации.
- `3` — ошибка сбора, анализа, доставки или сохранения состояния (даже при `--fail-on none`).

### Команды Telegram-бота

`/check`, `/helm`, `/degradation`, `/connections`, `/applications`, `/status`, `/releases`, `/ask <вопрос>`, `/help`.

### API и внешние контракты

- **Входящий HTTP API**: в репозитории отсутствует (`[TODO]`).
- **Публичная Go-библиотека (`pkg/`)**: пока отсутствует, весь код лежит в `internal/` (`[TODO]`, см. [`docs/PROVIDERS_DESIGN.ru.md`](docs/PROVIDERS_DESIGN.ru.md)).
- **Исходящий Webhook (`notify.webhook_url`)**: `POST` JSON (`status`, `source`, `title`, `message`, `alerts`, `incidents`) и опциональные заголовки `X-THREAD-ID`, `X-CHAT-ID`, `X-BOT-TOKEN`.
- **Исходящий `tgproxy` (`telegram.tgproxy_url`)**: `POST` JSON `{"message": "<html>"}` с заголовками `X-BOT-TOKEN`, `X-CHAT-ID` и опциональным `X-THREAD-ID`. Подробные схемы — в [`docs/INTEGRATIONS.ru.md`](docs/INTEGRATIONS.ru.md).

---

## Тестирование, деплой и лицензия

### Тестирование

```bash
go test ./...
go test -race ./...
```

Опциональный нагрузочный тест запросов против подготовленного VictoriaMetrics:

```bash
CONNECTIONS_COST_URL=http://127.0.0.1:18428 go test ./internal/detect/infra -run QueryCost -v
```

### Деплой

`[TODO]` — В репозитории пока нет `Dockerfile`, манифестов Kubernetes/Helm, systemd-юнита, `Makefile`/`Taskfile` и CI-пайплайнов. Для запуска соберите бинарник `go build -o endministator ./cmd/endministator` и запускайте в режиме `watch` или `bot`.

### Лицензия

`[TODO]` — Файл `LICENSE` в репозитории отсутствует.

---

## Открытые вопросы / `[TODO]`

- `[TODO]` Добавить файл `LICENSE`.
- `[TODO]` Решить, нужно ли унифицировать имя бинарника/CLI/env (`endministator`) с именем репозитория и модуля (`deploy-watcher`).
- `[TODO]` Добавить артефакты деплоя (`Dockerfile`, Helm-чарт или манифесты, systemd-юнит) и CI (тесты, линтер, сборка).
- `[TODO]` При необходимости добавить `AGENTS.md` / `CONTRIBUTING.md` и `Makefile` или `Taskfile`.
- `[TODO]` Реализовать публичную прослойку `pkg/` с реестром провайдеров из [`docs/PROVIDERS_DESIGN.ru.md`](docs/PROVIDERS_DESIGN.ru.md), если планируется подключение внешних плагинов.
