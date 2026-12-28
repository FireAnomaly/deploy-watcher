[English](INTEGRATIONS.md) | [Русский](INTEGRATIONS.ru.md)

# Подключение внешних зависимостей

Пошаговое руководство по подключению и настройке всех внешних систем, с которыми работает `deploy-watcher` (Endministator).

> Полный пример конфигурации: [`../config.example.yaml`](../config.example.yaml).
> Как устроен конвейер внутри: [`HOW_IT_WORKS.md`](HOW_IT_WORKS.ru.md).
> Проект расширяемой прослойки драйверов: [`PROVIDERS_DESIGN.md`](PROVIDERS_DESIGN.ru.md).

---

## 1. Grafana и стек телеметрии

Поддерживаются два способа доступа к Prometheus/VictoriaMetrics, Loki, Tempo и Pyroscope:

### Вариант A: через Grafana Datasource Proxy (рекомендуется для старта)

Один Grafana Service Account Token даёт доступ ко всем датасорсам через `/api/datasources/proxy/uid/<uid>`:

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

1. В Grafana: **Administration → Users and access → Service accounts → Add service account**.
2. Роль: `Viewer` (чтение датасорсов и `/api/health`). Если включено `notify.grafana_annotate_incidents: true`, добавьте право создания аннотаций (`Editor` или гранулярный `annotations:write`).
3. Выпустите токен и передайте его через переменную окружения `GRAFANA_TOKEN`.
4. Узнайте UID датасорсов из URL в Grafana (`Connections → Data sources → <источник>`) или через API `GET /api/datasources`.

### Вариант B: прямое подключение к хранилищам

Если агент работает внутри сети мониторинга и имеет прямой доступ к бэкендам, задайте URL в секции `direct` (любое непустое поле перекрывает Grafana Proxy для соответствующего источника; `grafana.url` при этом всё равно используется для генерации Explore-ссылок и аннотаций):

```yaml
direct:
  victoriametrics_url: "http://victoriametrics:8428"
  loki_url: "http://loki:3100"
  tempo_url: "http://tempo:3200"
  pyroscope_url: "http://pyroscope:4040"
```

> Минимум одно из `grafana.url` или `direct.victoriametrics_url` должно быть задано.

### Используемые HTTP-эндпоинты

| Клиент | Эндпоинт | Назначение |
|---|---|---|
| `GrafanaClient` | `GET /api/health` | Проверка доступности и версии (`/status`) |
| `GrafanaClient` | `GET /api/datasources` | Список датасорсов |
| `GrafanaClient` | `GET /api/alertmanager/grafana/api/v2/alerts?active=true` | Активные алерты Grafana Alerting |
| `GrafanaClient` | `POST /api/annotations` | Публикация аннотаций об инцидентах |
| `PrometheusClient` | `GET <prefix>/api/v1/query` | Instant PromQL/MetricsQL |
| `PrometheusClient` | `GET <prefix>/api/v1/query_range` | Range-запросы для `connections` |
| `PrometheusClient` | `GET <prefix>/api/v1/label/<label>/values` | Значения лейблов |
| `LokiClient` | `GET <prefix>/loki/api/v1/query_range` | Выборка логов (`flux-system`, сэмплы, `applications`) |
| `LokiClient` | `GET <prefix>/loki/api/v1/query` | Instant LogQL-метрики (`count_over_time`) |
| `TempoClient` | `GET <prefix>/api/search` | Поиск ошибочных и медленных трейсов |
| `PyroscopeClient` | `GET <prefix>/pyroscope/render` | Flamebearer JSON для top self-time функций |

Где `<prefix>` равен `""` при прямом URL или `"/api/datasources/proxy/uid/<uid>"` через Grafana Proxy.

HTTP-клиент не повторяет ответы `5xx`, чтобы не удваивать нагрузку на перегруженные источники (например, при `504` на тяжёлом range-запросе).

### Ожидаемые метрики и labels

- **Общий label кластера**: `cluster` (в `connections` серии без `cluster` пропускаются).
- **Flux / Helm**: `gotk_resource_info`, `workqueue_depth{job="flux"}`, `controller_runtime_reconcile_errors_total`, `kube_deployment_created{namespace="flux-system"}`.
- **Kubernetes / узлы**: `kube_node_status_condition`, `node_cpu_seconds_total`, `node_memory_MemAvailable_bytes`, `node_memory_MemTotal_bytes`, `node_filesystem_{avail,size}_bytes`, `node_nf_conntrack_entries*`, `kube_pod_container_status_*`, `kube_pod_status_phase`, `kube_deployment_{spec_replicas,status_replicas_available}`, `container_cpu_cfs_*`, `kubelet_volume_stats_*`.
- **Стек и RED**: `up`, `caddy_reverse_proxy_upstreams_healthy`, `caddy_http_request_*`, `kafka_brokers`, `kafka_topic_partition_leader`, `kafka_consumergroup_lag`, `kafkax_consumer_partition_stalled`, `mysql_up`, `mysql_replication_status`, `rpc_{server,client}_call_duration_seconds_*`.
- **Логи Loki**: labels `cluster`, `namespace`, `service_name`, `level`.

---

## 2. GitOps-репозиторий (Flux)

Нужен для проверки дрифта (`helm`) и обязателен для трекера релизов (`releases.enabled: true`). Доступны два **взаимоисключающих** режима:

### Вариант 1: локальный checkout (только чтение)

```yaml
helm:
  gitops_repo_path: "/path/to/gitops"
```

Или через CLI-флаг `--gitops-dir /path/to/gitops`. Агент не делает `git fetch`/`pull` — обновление checkout остаётся на вашей стороне.

### Вариант 2: управляемый клон

```yaml
helm:
  gitops_repo_url: "ssh://git@github.com/org/gitops.git"
  gitops_repo_dir: ""   # пусто = ~/.cache/endministator/gitops
  gitops_repo_ref: ""   # пусто = ветка по умолчанию
  gitops_clusters: ["production", "dev"]
```

- При отсутствии `.git` агент выполняет `git clone --quiet` (с `--branch <ref> --single-branch`, если задан `gitops_repo_ref`).
- Перед каждым сканом / шагом релизов выполняет `fetch --prune` и `reset --hard FETCH_HEAD` (при заданном `ref`) или `pull --ff-only` (если `ref` пуст). Не указывайте рабочую директорию разработчика!
- Команды `git` запускаются с `GIT_TERMINAL_PROMPT=0` и по умолчанию `GIT_SSH_COMMAND="ssh -o BatchMode=yes"` (при необходимости переопределите `GIT_SSH_COMMAND` в окружении процесса).
- Ошибка синхронизации возвращается как `watcher error` — дрифт в таком проходе не заявляется.

### Ожидаемая структура для `releases`

- `apps/<cluster>/*.yaml` → kustomization `apps`, namespace по умолчанию берётся из `releases.default_apps_namespace` (`"default"`), если `metadata.namespace` не задан.
- `infrastructure/<cluster>/*.yaml` → kustomization `infrastructure`.
- `clusters/...` → kustomization `flux-system`.
- Игнорируются: `kustomization.yaml`/`kustomization.yml`, `*.sops.yaml`, `*.enc.yaml`.
- Опциональные git-трейлеры в теле коммита: `Flux-Env`, `Triggered-By`, `Source`.

---

## 3. Helm-репозитории и OCI-реестры

Источники чартов автоматически обнаруживаются из `gotk_resource_info` (`HelmRepository`). Для приватных реестров или переопределения URL используйте `helm.repositories` (name-based override, действует во всех кластерах и namespace):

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

- **Helm (`type: helm`)**: запрашивает `<url>/index.yaml` и сравнивает версии по SemVer 2.0 (игнорируя prerelease).
- **OCI (`type: oci`)**: запрашивает `/v2/<repo>/tags/list` с поддержкой Basic Auth и Bearer token challenge (`WWW-Authenticate`). Пагинация ограничена **5 страницами** — при наличии следующей страницы возвращается ошибка неполного каталога.

---

## 4. OpenRouter и совместимые LLM-провайдеры

```yaml
openrouter:
  enabled: false # Обязательный явный opt-in (или флаг --openrouter-api-key)
  base_url: "${OPENROUTER_BASE_URL:-https://openrouter.ai/api/v1}"
  api_key: "${OPENROUTER_API_KEY}"
  model: "openrouter/free"
  http_referer: "https://github.com/FireAnomaly/deploy-watcher"
  include_evidence_samples: false
  timeout: "60s"
  max_tokens: 4096
```

- Наличие `OPENROUTER_API_KEY` **не** включает интеграцию при `enabled: false`.
- Можно указать любой OpenAI/OpenRouter-совместимый прокси через `base_url` / `OPENROUTER_BASE_URL` / `--openrouter-base-url`.
- `http_referer` передаётся в заголовке `HTTP-Referer`.
- По умолчанию `Evidence.Samples` исключаются из промпта. При `include_evidence_samples: true` (или `digest.include_log_samples: true`) данные проходят best-effort redaction (ключи, токены, JWT, PEM, email, IP, телефоны), но это не гарантирует 100% анонимизации — для чувствительной инфраструктуры используйте внутренний LLM-endpoint.

---

## 5. Telegram Bot API, `tgproxy` и Webhook

### Прямой Telegram Bot API

```yaml
telegram:
  enabled: false # авто-включается, если заданы bot_token и chat_id (или tgproxy_url)
  bot_token: "${TELEGRAM_BOT_TOKEN}"
  api_url: "${TELEGRAM_API_URL:-https://api.telegram.org}"
  chat_id: "${TELEGRAM_CHAT_ID}"
  thread_id: "${TELEGRAM_THREAD_ID}"
  thread_ids:
    helm: "101"
    degradation: "102"
    connection: "103"
  allowed_chat_ids: []   # обязателен allowlist, числовой chat_id или allow_all_chats: true
  allow_all_chats: false
  poll_timeout: "25s"
  watch_on_bot: true
  rich_messages: true
```

- Без политики доступа (`allowed_chat_ids`, числовой `chat_id` или явный `allow_all_chats: true`) бот отказывается запускаться.
- В супергруппах с топиками маршрутизация по категориям настраивается через `thread_ids` (`helm`, `degradation`, `connection`).
- При `deployments.enabled: true` выдайте боту право закреплять сообщения (`pinChatMessage`) и запрашивать `getChat`.
- `rich_messages: true` использует `sendRichMessage` (до 32k символов) и автоматически откатывается на разбивку `sendMessage` (≤ 3800 UTF-16 видимых символов), если API не поддерживает метод или включён `tgproxy_url`.
- Команды бота: `/check`, `/helm`, `/degradation`, `/connections`, `/applications`, `/status`, `/releases`, `/ask <вопрос>`, `/help`.

### HTTP alert relay (`tgproxy`)

Если прямой доступ к Bot API недоступен или push-уведомления идут через ретранслятор:

- Задайте `telegram.tgproxy_url` (или `TGPROXY_URL` / `--tgproxy-url`).
- Протокол: `POST <tgproxy_url>` с JSON `{"message": "<html>"}` и заголовками:
  - `X-BOT-TOKEN: <bot_token>`
  - `X-CHAT-ID: <chat_id>`
  - `X-THREAD-ID: <thread_id>` (если задан)
- Inline-кнопки (`ack`/`silence`) и `sendRichMessage` через `tgproxy` не передаются — используется классический HTML.

### Generic Webhook (`notify.webhook_url`)

- Протокол: `POST <webhook_url>` (`Content-Type: application/json`, таймаут `10s`).
- Заголовки (если заданы в `notify`): `X-THREAD-ID`, `X-CHAT-ID`, `X-BOT-TOKEN`.
- Тело запроса (совместимо с Grafana/tgproxy webhook):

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

## 6. Переменные окружения и CLI-флаги

В YAML поддерживается подстановка `${VAR}` и `${VAR:-default}` (при загрузке файла).

Приоритет источников: **CLI-флаги → переменные окружения → YAML-конфиг → встроенные дефолты** (секретные поля из env заполняются, только если соответствующее поле в YAML пусто).

| Env-переменная | CLI-флаг | Поле конфига |
|---|---|---|
| `GRAFANA_URL` | — | `grafana.url` |
| `GRAFANA_TOKEN` | — | `grafana.token` (если пусто) |
| `VICTORIAMETRICS_URL` | — | `direct.victoriametrics_url` |
| `LOKI_URL` | — | `direct.loki_url` |
| `TEMPO_URL` | — | `direct.tempo_url` |
| `PYROSCOPE_URL` | — | `direct.pyroscope_url` |
| `OPENROUTER_API_KEY` | `--openrouter-api-key` | `openrouter.api_key` (флаг также включает `enabled: true`) |
| `OPENROUTER_BASE_URL` | `--openrouter-base-url` | `openrouter.base_url` |
| `OPENROUTER_MODEL` | `--openrouter-model` | `openrouter.model` |
| `TELEGRAM_BOT_TOKEN` | `--tg-token` | `telegram.bot_token` |
| `TELEGRAM_API_URL` | `--tg-api-url` | `telegram.api_url` |
| `TELEGRAM_CHAT_ID` | `--tg-chat-id` | `telegram.chat_id` |
| `TELEGRAM_THREAD_ID` | `--tg-thread-id` | `telegram.thread_id` |
| `TGPROXY_URL` | `--tgproxy-url` | `telegram.tgproxy_url` |
| `OCI_REGISTRY_USER` / `OCI_REGISTRY_PASSWORD` | — | подстановка в `helm.repositories[].username/password` |
| `ENDMINISTATOR_WEBHOOK_URL` | — | подстановка в `notify.webhook_url` |
