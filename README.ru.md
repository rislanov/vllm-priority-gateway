[English](README.md) | [Русский](README.ru.md)

# vLLM Priority Gateway

[![CI](https://github.com/rislanov/vllm-priority-gateway/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/rislanov/vllm-priority-gateway/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/rislanov/vllm-priority-gateway)](https://github.com/rislanov/vllm-priority-gateway/releases/latest)
[![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go)](go.mod)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**Защищает высокоприоритетные inference-нагрузки в общих GPU-кластерах vLLM.**

vLLM Priority Gateway — лёгкий слой policy, admission и routing перед **существующими серверами [vLLM](https://docs.vllm.ai/)**. Приложения продолжают использовать стандартный OpenAI API: достаточно изменить base URL, использовать выданный gateway ключ и оставить развёртывание моделей и GPU scheduling существующей инфраструктуре.

**Проверено на реальном vLLM с GPU NVIDIA**, включая saturation, изоляцию приоритетов, отказ и восстановление backend-серверов, streaming и сохранность состояния после перезапуска. [Результаты проверки](docs/acceptance-evidence.md).

## Какую проблему решает

Когда production API, интерактивные агенты и пакетные задания используют общий кластер vLLM, фоновая работа может занять мощности, нужные пользовательским запросам. Нужен способ защитить важный трафик, ограничить потребление каждого клиента и направить запросы на здоровые backend-серверы со свободными ресурсами.

Обычный HTTP load balancer распределяет запросы, но обычно не знает:

- какой клиент может потреблять общую GPU capacity;
- какой запрос относится к production, а какой — к background;
- сколько запросов выполняется и ожидает внутри scheduler каждого vLLM;
- насколько занят KV cache;
- когда нужно первым отклонить низкоприоритетный трафик;
- какой backend лучше сохраняет prefix-cache locality.

Gateway объединяет server-side policy клиента с live health и Prometheus-метриками vLLM:

```text
production requests  ── high ────────┐
interactive agents   ── normal ──────┼──► общая vLLM capacity
nightly / eval jobs  ── background ──┘

                         GPU pressure растёт

background traffic ──► throttled / 429
production traffic ──► остаётся admitted
```

## Место в кластере

```text
                    Существующая inference-инфраструктура

 Production API ────────┐
                        │  llmgw_prod_*     priority: high
 Coding agents ─────────┼──────────────────────────────────┐
                        │  llmgw_agents_*   priority: normal
 Batch / eval jobs ─────┘  llmgw_batch_*    priority: background
                                                            │
                                                            ▼
                                              ┌───────────────────────┐
                                              │ vLLM Priority Gateway │
                                              │ auth / policy         │
                                              │ admission control     │
                                              │ pressure-aware route  │
                                              │ session affinity      │
                                              │ circuit breakers      │
                                              └───────────┬───────────┘
                                                          │
                                      ┌───────────────────┼───────────────────┐
                                      ▼                   ▼                   ▼
                               vLLM GPU node A     vLLM GPU node B     vLLM GPU node C
```

Gateway **не** развёртывает модели, не планирует GPU и не заменяет Kubernetes, Slurm или существующие lifecycle-инструменты vLLM. Он решает, **кто получает общую inference capacity и на какой экземпляр vLLM направить запрос**.

Для развёртывания нужны один статический Go-бинарник и выбранное хранилище: SQLite для одного gateway по умолчанию или PostgreSQL 16+ для нескольких реплик с общей координацией. См. [руководство PostgreSQL production](docs/postgresql-production.md).

В PostgreSQL можно [вынести миграции в отдельный Job и проверять схему при запуске сервиса](docs/postgresql-production.md#separate-migration-job-and-gateway-startup) — `/gateway migrate`, `/gateway serve --schema=verify`. [Обновление с v0.7.0 до v0.10.0](docs/releases/v0.10.0.md).

## Инженерные особенности

- Server-side priority: входящие priority headers и JSON-поля удаляются и заменяются сохранённой policy клиента.
- Явные model ACL и per-client concurrency limits.
- Независимый health/metrics polling backend-серверов, EWMA pressure и hysteretic pool states.
- Least-pressure routing, мягкая session affinity, drain и раздельные таймауты заголовков для потоковых и обычных запросов.
- Pool-wide safety limits и per-backend circuit breakers.
- Немедленный streaming и propagation отмены downstream-клиента.
- Metadata-only аналитика запросов и токенов без сохранения prompts и сгенерированного текста.
- Встроенные Basic-authenticated, CSRF-protected Admin UI и JSON Admin API.
- Prometheus, структурированные completion logs и готовый causal Grafana dashboard.

## Быстрый старт за 5 минут

Этот путь подключает опубликованный gateway к уже работающим vLLM. Gateway должен обращаться к `/health`, `/metrics` и `/v1/*` каждого зарегистрированного сервера.

1. Создайте `.env` с независимо сгенерированными секретами:

   ```dotenv
   LLMGW_ADMIN_USERNAME=operator
   LLMGW_ADMIN_PASSWORD=replace-with-at-least-16-random-bytes
   LLMGW_API_KEY_HMAC_SECRET=replace-with-at-least-32-random-bytes
   ```

2. Запустите опубликованный образ с постоянным SQLite volume:

   ```console
   docker pull ghcr.io/rislanov/vllm-priority-gateway:0.10.0
   docker volume create llmgw-data
   docker run -d --name vllm-priority-gateway --restart unless-stopped -p 127.0.0.1:8080:8080 --env-file .env -v llmgw-data:/data ghcr.io/rislanov/vllm-priority-gateway:0.10.0
   ```

3. Откройте `http://127.0.0.1:8080/admin` и создайте:

   - model pool с публичным и upstream именем модели;
   - каждый экземпляр vLLM как отдельный backend;
   - клиента с priority, concurrency и model access;
   - API-ключ клиента. Скопируйте его сразу: полный секрет показывается один раз.

4. Переключите OpenAI-клиент на gateway:

   ```python
   from openai import OpenAI

   client = OpenAI(
       base_url="http://127.0.0.1:8080/v1",
       api_key="llmgw_...",
   )

   response = client.chat.completions.create(
       model="your-public-model",
       messages=[{"role": "user", "content": "Review this function."}],
   )
   ```

Для автономной GPU-среды с двумя реальными vLLM, проверки checksum релиза, точных Admin-значений, inference probes и cleanup используйте [полный локальный real-vLLM demo](docs/local-demo.ru.md).

## Admin UI

Встроенный интерфейс по умолчанию доступен по адресу `/admin`. Если обратный
прокси удаляет префикс пути, укажите в `LLMGW_ADMIN_BASE_PATH` полный внешний
путь, например `/api/my-gateway/admin`. См. [пример настройки прокси](docs/deployment.md#admin-ui-behind-a-prefix-stripping-proxy)
и [инструкцию по обновлению до v0.9.0](docs/releases/v0.9.0.md#upgrade-from-v080).

### Состояние gateway и backend-серверов

![Dashboard gateway со здоровым пулом и backend](docs/images/admin-dashboard.jpg)

### Выдача и отзыв API-ключей

![Список API-ключей и форма выдачи](docs/images/admin-api-keys.jpg)

### Metadata-only аналитика

![Графики запросов, токенов и cache usage](docs/images/admin-analytics.jpg)

В Compose у обеих нод vLLM включён `--enable-prompt-tokens-details`: gateway сохраняет `usage.prompt_tokens_details.cached_tokens`, когда vLLM его возвращает. Для отдельно запущенных нод включите тот же флаг, чтобы видеть чтения из кеша в аналитике. Пресеты времени на странице Analytics сдвигаются при обновлении страницы; вручную заданный диапазон From/To остаётся фиксированным.

## Клиентский API

```text
GET  /v1/load?model=<public-model>
GET  /v1/models
POST /v1/chat/completions
POST /v1/completions
POST /v1/responses
```

Авторизованный клиент может опрашивать `/v1/load` перед отправкой работы. Ручка возвращает для пула модели уровень `free`, `medium`, `loaded` или `unavailable`; контракт ответа и рекомендации по polling описаны в [руководстве по эксплуатации](docs/operations.md#client-side-load-polling).

Для prefix-cache locality передавайте один непрозрачный `X-LLM-Session-Id` в последовательных запросах агента или диалога. Значение ограничено, не попадает в логи и metric labels и удаляется перед forwarding. Health, drain, свежесть метрик, circuit state и pressure всегда важнее affinity.

Заголовки сессий OpenCode, Pi (PiCode), Codex и Claude Code также распознаются автоматически. Явный `X-LLM-Session-Id` имеет приоритет над заголовками клиентов. [Список заголовков и порядок выбора](docs/operations.md#backend-monitoring-and-routing).

## Production и эксплуатация

При `stream: true` шлюз по умолчанию ждёт заголовки 30 секунд и допускает один повтор на другом бэкенде. При `false`, `null` или без поля `stream` он ждёт до пяти минут без повтора после таймаута заголовков. Для остальных значений шлюз возвращает HTTP 400.

Значения для каждого режима имеют приоритет над явно заданными общими настройками. Чтобы включить новые значения по умолчанию, удалите `LLMGW_RESPONSE_HEADER_TIMEOUT=30s` и `LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES=1` из старого `.env`, проверьте [настройки режимов](docs/operations.md#inference-header-timeouts), пересоздайте контейнеры и сверьте журнал запуска. Для сохранения прежнего поведения оставьте обе переменные на всех репликах.

В пуле можно включить допуск по размеру запроса с лимитами входных, выходных и зарезервированных токенов. Для High и Critical сохраняется аварийный допуск с лимитами на реплику. См. [настройку допуска](docs/operations.md#request-size-admission).

- [Production deployment](docs/deployment.md): Docker/systemd, TLS reverse proxy, secrets, backup и restore.
- [Operations guide](docs/operations.md): readiness, routing, drain/resume, circuits, pool safety, метрики, логи и recovery.
- [Real-vLLM E2E runbook](docs/real-vllm-priority-e2e.md): smoke, priority, saturation, drain и resilience.
- [Real-GPU validation](docs/real-gpu-testing.md): compatibility и калибровка порогов на целевом железе.

| Endpoint | Назначение |
|---|---|
| `/healthz` | Liveness процесса |
| `/readyz` | Готовность конфигурации, координации и аналитики |
| `/inference-readyz` | Доступная inference capacity; HTTP `503`, если её нет |
| `/coordination-readyz` | Строгая готовность PostgreSQL-координации |
| `/v1/load?model=...` | Авторизованный сигнал нагрузки для конкретной модели |
| `/metrics` | Prometheus telemetry |
| `/admin` | Интерфейс оператора |

Observability overlay запускает Prometheus и добавляет dashboard **Gateway Decisions**:

```console
docker compose --env-file .env -f compose.yaml -f compose.observability.yaml up -d --build --wait --wait-timeout 900
```

Dashboard показывает pressure пула → точные причины Low 429 → остаётся ли High admitted → ожидание High внутри gateway. Он не называет latency перегруженной GPU стабильной.

## Тестирование и проверка на реальном vLLM

Релизные артефакты и поведение при перегрузке проверены на реальной inference-среде:

- NVIDIA RTX 4070 Ti с 12 ГБ VRAM;
- два `vllm/vllm-openai:v0.28.0` с моделью `Qwen/Qwen3-0.6B`;
- saturation при `GatewayInflight=16` и `TotalWaiting=14`;
- низкоприоритетные probes отклонялись, а High/Critical продолжали admission;
- проверены backend drain, pool safety limits, открытие и восстановление circuit breaker;
- streaming, restart gateway и сохранность SQLite проверены на реальном vLLM;
- propagation отмены downstream-клиента покрыта детерминированными integration tests;
- отдельный Prometheus/Grafana-сценарий воспроизвёл цепочку pressure → shedding → admission.

Под записанной нагрузкой защищённый High-запрос продолжал admission, однако latency первого байта выросла примерно с `187ms` до `561ms`. Evidence доказывает изоляцию admission, а не неизменность GPU latency при saturation.

- [Acceptance evidence](docs/acceptance-evidence.md) связывает claims с automated tests и записанными hardware runs.
- [Automated real-vLLM E2E](docs/real-vllm-priority-e2e.md) содержит opt-in deployed tests.
- [Real-GPU validation](docs/real-gpu-testing.md) определяет retained evidence и production calibration.

```bash
make test
make test-race
make vet
make build
make container-smoke  # нужен Docker
LLMGW_POSTGRES_TEST_DSN='postgres://...' make test-postgres  # opt-in
```

## CI и релизы

Для pull request и push в `main` параллельно запускаются unit tests, Go race detector, `go vet`, сборка бинарника gateway, Docker-образа и браузерные тесты Admin UI. Агрегированный status **Unit tests and builds** становится успешным только после всех шести jobs и используется как required branch check. CI не публикует артефакты.

Release workflow запускается вручную, проверяет выбранный стабильный SemVer-тег, публикует Linux `amd64`/`arm64` архивы с checksum и multi-platform образ в GHCR. Использование артефактов описано в [Production deployment](docs/deployment.md), точный release-контракт — в [workflow](.github/workflows/release.yml).

## Текущие ограничения

- SQLite поддерживает один gateway; PostgreSQL 16+ поддерживает несколько реплик с общими durable admission leases и circuit state.
- Статическая регистрация backend-серверов оператором; нет service discovery и autoscaling.
- PostgreSQL поддерживает распределённые RPM и soft-TPM лимиты. Billing и GPU/NVML scheduling остаются за рамками текущей версии.
- Priority admission отклоняет новую низкоприоритетную работу, но не прерывает уже допущенную генерацию.
- Мягкая session affinity улучшает locality, не анализируя KV blocks и содержимое prefix.
- Для управления используется Basic auth. TLS, OIDC/RBAC, audit trail и secret manager должны предоставляться окружением.
- Capacity hints сохраняются для будущей совместимости, но пока не влияют на вес маршрутизации.

Более широкий целевой объём Production V1 описан в [технической спецификации](docs/technical-specification.md).

## Разработка

Требования: Go 1.27.3 или новее, macOS или Linux. SQLite-драйвер написан на чистом Go, поэтому CGO не требуется.

```bash
make test
make test-race
make vet
make build
make build-linux-amd64
make build-e2e-linux-amd64
```

Для тестов копирования API-ключей нужен Node.js 24. Тесты запускают отдельный локальный gateway на порту `18081` с временной SQLite-базой и проверяют полный ключ, реальный буфер обмена, обычный HTTP, отказ доступа, ручное копирование и одноразовый показ на desktop и mobile:

```bash
npm ci --prefix tests/browser
cd tests/browser && npx playwright install chromium && cd ../..
make test-web
```

Только JavaScript unit-тесты без установки браузера: `make test-web-unit`.

## Документация

- [Полный локальный real-vLLM demo](docs/local-demo.ru.md)
- [Production deployment](docs/deployment.md)
- [Operations guide](docs/operations.md)
- [API токенизации, примеры и порядок обновления](docs/operations.md#tokenization)
- [PostgreSQL в production и обновления](docs/postgresql-production.md#automatic-coordination-upgrades)
- [Стабильный контракт координации от v0.7.0 и rolling update](docs/coordination-compatibility.md)
- [Technical specification](docs/technical-specification.md)
- [Acceptance evidence](docs/acceptance-evidence.md)
- [English README](README.md)

## Лицензия

Проект распространяется под [лицензией Apache, версия 2.0](LICENSE) (SPDX: `Apache-2.0`).

Профиль PostgreSQL 16+ поддерживает несколько реплик gateway с общими leases, RPM/soft-TPM, circuit generations и probe permits. SQLite остаётся профилем по умолчанию для одного экземпляра. См. [руководство PostgreSQL production](docs/postgresql-production.md).
