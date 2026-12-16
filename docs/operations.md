# Operations guide

This guide covers the runtime behavior that operators need after deployment. For installation and release verification, see the [production deployment guide](deployment.md).

## Readiness endpoints

The gateway exposes four intentionally different health signals:

| Endpoint | Meaning |
|---|---|
| `/healthz` | The process is alive. |
| `/readyz` | Selected persistence profile and in-memory registry initialized; component states report PostgreSQL degradation. Admin access remains available if inference capacity is zero. |
| `/inference-readyz` | At least one enabled pool and backend are eligible for inference. Returns HTTP `503` when no inference capacity is available. |
| `/coordination-readyz` | Strict PostgreSQL coordination, compatibility, configuration-freshness, and circuit-refresh gate. Returns HTTP `503` while degraded. |

Use `/inference-readyz` as the load-balancer signal for client traffic.
On startup and recovery, a healthy backend counts only after its pool is
available for admission. The pool observer runs at the metrics interval.
A 200 response means at least one pool and matching backend passed the
checks. Individual requests can still hit admission limits. Check
`/v1/load` for a specific model. Transient congestion does not fail the
probe because removing a gateway from service cannot create GPU capacity.

## Client-side load polling

An authenticated client that can delay or pace its own work may poll `GET /v1/load?model=<public-model>` with its normal gateway Bearer key. This is a model-pool signal, not a gateway-wide average. A successful evaluation always returns HTTP `200`; the `level` field carries the decision signal:

| `level` | Internal pool state | Suggested client behavior |
|---|---|---|
| `free` | `normal` | Submit work normally. |
| `medium` | `busy` | Reduce concurrency or admit only higher-value work. |
| `loaded` | `saturated` or `emergency` | Delay optional work and retry the status check later. |
| `unavailable` | No backend can currently serve the model | Do not submit work; retry the status check with backoff. |

Example response:

```json
{
  "model": "qwen",
  "level": "medium",
  "poolState": "busy",
  "bestBackendPressure": 0.72,
  "availableBackends": 2,
  "waitingRequests": 3,
  "gatewayInflight": 8,
  "configRevision": 42,
  "evaluatedAt": "2026-09-13T14:00:00Z"
}
```

`availableBackends` counts enabled, non-draining backends with healthy and fresh monitoring data, circuit capacity, and a resolvable upstream secret. `bestBackendPressure`, `waitingRequests`, and `gatewayInflight` are diagnostic snapshots; clients should branch on the stable `level` vocabulary rather than duplicate the gateway's thresholds.

Poll on a timer appropriate for the workload, add random jitter, and increase the delay while the result stays `loaded` or `unavailable` to avoid a synchronized polling herd. Treat `401`, `400`, and `403` as configuration or access errors rather than load signals. Responses use `Cache-Control: no-store` and include `X-Request-Id` for diagnostics.

The result is advisory and does not reserve capacity: load may change between the check and the inference request, and normal `429`/`503` handling remains required. Polls are excluded from inference request analytics and do not consume an admission or backend lease.

## Backend monitoring and routing

Each enabled backend has independent health and Prometheus scrapes. The gateway derives EWMA pressure from running requests, waiting requests, and KV-cache utilization, applies hysteresis to pool state, and routes to the least-pressured eligible backend.

Send a stable opaque `X-LLM-Session-Id` for consecutive requests from one agent or conversation. Rendezvous hashing improves prefix-cache locality while health, freshness, drain state, retry exclusions, and live pressure keep precedence. The identifier is limited to 256 bytes, is not logged or used as a metric label, and is removed before forwarding to vLLM.

This is locality-aware routing, not a distributed KV-block index. A session can move when its preferred backend becomes unavailable or overloaded.

The first nonempty header in this order supplies the session ID (header names are case-insensitive):

| Priority | Header | Client / purpose |
|---|---|---|
| 1 | `X-LLM-Session-Id` | Explicit gateway override |
| 2 | `X-OpenCode-Session` | OpenCode |
| 3 | `X-Claude-Code-Session-Id` | Claude Code |
| 4 | `Session-Id` | Codex and Pi Codex transport |
| 5 | `Session_id` | Older Codex and Pi OpenAI transport |
| 6 | `X-Session-Affinity` | Pi completions transport |
| 7 | `X-Session-Id` | Pi OpenRouter transport |
| 8 | `X-Client-Request-Id` | Pi-only fallback when `User-Agent` starts with `pi (` |

PiCode here refers to the Pi coding agent. Header emission depends on the client version, provider and cache settings. Because `X-Client-Request-Id` identifies a single request in many other clients, the gateway treats it as a session ID and removes it only when Pi's `User-Agent` is present. Other clients keep that header and can supply `X-LLM-Session-Id` as an explicit stable conversation ID. If the client sends none of these headers, routing remains least-pressure. These aliases apply to the gateway's existing OpenAI-compatible endpoints; recognizing Claude's header does not add the Anthropic Messages API.

Values are trimmed and scoped to the authenticated client and model pool. Every applicable alias is checked against the 256-byte limit, including lower-priority aliases. Repeated values for one header must agree after trimming; conflicting duplicates return HTTP `400` with `invalid_request_error`. Different header names may have different values; precedence resolves them. Applicable session headers are removed before forwarding, including unused aliases, and their values are never recorded in gateway logs or metric labels.

Client references: [OpenCode request headers](https://github.com/anomalyco/opencode/blob/e207624c48159b03dbe17dbc8e51bbcf23e72df5/packages/opencode/src/session/llm/request.ts), [Claude Code changelog](https://github.com/anthropics/claude-code/blob/ab9b2cf7bb9e4f98ff264c07a22e46d83c29c558/CHANGELOG.md), [Codex session headers](https://github.com/openai/codex/blob/455318c2020d75ae7d66d6ccf19defda97edec34/codex-rs/codex-api/src/requests/headers.rs), [Pi responses](https://github.com/earendil-works/pi/blob/9767ba275f3e9a5ee0f5c5342249b629ab1b2282/packages/ai/src/api/openai-responses.ts), [Pi completions](https://github.com/earendil-works/pi/blob/9767ba275f3e9a5ee0f5c5342249b629ab1b2282/packages/ai/src/api/openai-completions.ts).

## Circuit breaker and pool safety

Each managed backend has a circuit: process-local in SQLite mode and PostgreSQL-coordinated in PostgreSQL mode. With the default configuration, five qualifying failures in 30 seconds open it for 15 seconds; one half-open probe is then allowed. Connection, DNS, TLS, response-header, upstream `5xx`, and upstream response-body failures count against the circuit. Downstream cancellation and write failure are neutral.

An upstream `5xx` is forwarded and is not retried. Header timeouts use the [mode policy](#inference-header-timeouts). Other transport failures and eligible pre-commit read failures allow one retry, counting all previous retries. Committed responses are never retried.

Each model pool has two optional guards:

- `MaxGatewayInflight` atomically bounds admitted requests across all clients in the pool.
- `MaxWaiting` rejects new work when the latest healthy and fresh aggregate vLLM waiting count reaches the configured limit.

Both guards return the bounded `429 gateway_overloaded` envelope before per-client priority can bypass capacity protection. Zero disables the corresponding limit; calibrate non-zero values against the selected model, GPU, and vLLM configuration.

### Reserved admission capacity

Set `highPriorityReserve` on a model pool through the Admin API or the **High/Critical reserve** field on the Backends page. It defaults to `0`. A positive reserve requires `maxGatewayInflight > 0` and cannot exceed that limit. For example:

```json
{"publicModelName":"shared-model","upstreamModelName":"upstream-model","enabled":true,"maxGatewayInflight":20,"highPriorityReserve":6,"maxWaiting":0}
```

Normal and Background together can hold at most 14 leases; High and Critical can use the remaining capacity up to the total of 20. Idle reserved capacity cannot be borrowed. High/Critical requests still obey their client concurrency, RPM/TPM, backend eligibility, pool waiting and total inflight checks. Lower-priority reserve refusals return the existing `429 gateway_overloaded` envelope and `Retry-After`; metrics and structured logs identify them as `pool_priority_reserve`.

Pool PUT requests replace all configurable fields. Omitting `highPriorityReserve` resets it to `0`; API clients editing a reserved pool must include its current value. Raising the reserve or lowering the total limit does not cancel admitted requests: admission waits for existing occupancy to fall below the new boundaries. Changing a client's class affects future requests; each active lease keeps its admission class.

PostgreSQL enforces this policy globally across compatible replicas. SQLite enforces it within its supported single-process profile. This reserves gateway admission slots, not GPU memory, KV blocks or execution time, and does not preempt active generations. Bound background request size or use a dedicated inference pool when strict latency isolation is required. During PostgreSQL degradation, the separate per-replica emergency caps apply; they are not a globally coordinated reserve. See the [upgrade and outage rules](postgresql-production.md#priority-reserve-upgrade).

Circuit and pool leases are process-local in the SQLite profile. PostgreSQL mode distributes both across compatible gateway replicas.

The single-replica inference admission and circuit coordinators retain idempotency history for up to 24 hours, with at most 65,536 admission receipts and 65,536 circuit attempts in memory. At either bound, the oldest terminal records are evicted in `O(log N)` time before admitting new work; a stream of rejected or completed requests therefore cannot grow heap or disk without bound and cannot consume active-operation capacity. The coordinator fails closed only when its entire bound is occupied by active operations. Retention is best-effort under capacity pressure and does not survive a process restart. Deploy PostgreSQL when durable cross-replica coordination is required. Utility tokenization has the separate per-client budget and bounded replay window described in [Tokenization](#tokenization).

## Inference header timeouts

| Request | Per-attempt wait | Additional attempts after header timeout |
|---|---|---|
| `stream: true` | `LLMGW_STREAMING_RESPONSE_HEADER_TIMEOUT` (30s) | `LLMGW_STREAMING_RESPONSE_HEADER_TIMEOUT_RETRIES` (1) |
| Absent, `false` or `null` | `LLMGW_NON_STREAMING_RESPONSE_HEADER_TIMEOUT` (5m) | `LLMGW_NON_STREAMING_RESPONSE_HEADER_TIMEOUT_RETRIES` (0) |

Each field takes its mode override, then its explicit global setting, then
the default above. Use positive Go durations and integer retry limits 0–8.
Zero disables header retries. Empty or invalid values prevent startup even
if overridden. Global timeouts still apply to the shared utility client.
Each distinct timeout adds an idle pool of up to 256 connections, 64 per
host, with at most three pools including the utility client.

For an upgrade retaining old behavior, pin `LLMGW_RESPONSE_HEADER_TIMEOUT=30s`
and `LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES=1` on every replica and check for
mode overrides. To adopt the new defaults after rollout, remove both pins
(including old copied example values), recreate containers and verify
`inference header policy` at startup. The inheritance warning identifies
each affected mode and setting. Allow time for active requests to drain.
Crossing schema 7 to 8 still requires the [separate stop/start procedure](coordination-compatibility.md#analytics-migration-000008).

Chat Completions, Completions and Responses accept a top-level `stream`
of `true`, `false` or `null`. The gateway forwards explicit `null` as `false`
and leaves an omitted field absent. Both select the non-streaming policy.
This supports OpenAI Python callers that pass `stream=None`. Strings
(including `"true"` and `"false"`), numbers, arrays and objects return
HTTP 400 before forwarding.

Estimate batch header time from upstream queue delay, prompt processing,
output tokens divided by measured tokens per second and margin. For example,
20 s queued + 10 s prefill + 4,000 tokens at 20 tokens/s + 40 s margin
gives 270 s. Validate the five-minute starting point against tail latency
under load. With one 300 s attempt, 15 s admission and 30 s body transfer,
allow 360 s at the reverse proxy and a finite 380 s client deadline
(e.g. `curl --max-time 380`). Include all possible attempts, connection
setup and body time when adjusting budgets. The header timer ends once
headers arrive. Treat `/v1/load` as advisory. Honor `Retry-After` and bound
client retries with jitter. A timed-out generation can still consume GPU
time while another backend repeats it.

Compare `llmgw_response_header_timeouts_total` with
`llmgw_response_header_timeout_retries_total` by `mode` (streaming or
non_streaming). Cancellation or lack of an alternate can prevent a retry.

## Draining a backend

Before planned vLLM maintenance:

1. Open **Admin → Backends**.
2. Select **Drain** for the backend.
3. Wait for existing streams and gateway in-flight requests to finish.
4. Stop or upgrade vLLM.
5. Restore vLLM and wait for health and metrics to become fresh.
6. Select **Resume**.

The gateway reloads every committed Admin change without a process restart.

## Usage analytics and retention

The Analytics page provides UTC presets and exact ranges, client/model/usage filters, summary counters, request and token charts, a newest-first request table, and CSV export.

Analytics is metadata-only. It stores timestamps, generated request IDs, configured client/model/backend identifiers, HTTP status, duration, TTFT, retry/disconnect fields, and nullable token counts. It does **not** store prompts, messages, generated text, request or response bodies, authorization headers, or API-key secrets.

`LLMGW_ANALYTICS_RETENTION` controls how long completed request details are kept. The default is `720h` (30 days) on PostgreSQL and `2160h` (90 days) on SQLite. Set it to `0` to disable automatic deletion. Apply a new retention setting by restarting the gateway. Increasing retention applies to details still on disk and future requests. PostgreSQL records the time boundary of deleted details.

On PostgreSQL the collector runs in the background at startup and hourly. Each pass has a two-minute budget and deletes up to 50,000 expired rows per transaction with a 100 ms pause after a full batch. Each batch has a two-second deadline to limit contention with analytics writes. Cleanup skips locked request rows. A later pass retries outstanding work. PostgreSQL keeps daily totals and the last observed client and model names indefinitely. Request lists and CSV exports follow the detailed retention window. Historical summaries show their effective UTC dates when a partial archived day must be included in full. The analytics JSON reports the adjusted summary interval in `effectiveFrom` and `effectiveTo`.

The configured cutoff is `detailsFrom`. The later of this cutoff and the recorded deletion boundary is `detailsCompleteFrom`. These fields are omitted when their respective boundaries do not exist. When `detailsPartial` is true, cleanup or the configured retention window may have excluded some details in the selected range. The table and CSV still include surviving records within the configured window, including late arrivals. This boundary only accounts for retention. It cannot detect failed writes or gaps that predate migration 000008.

Size storage for request rate times retention. SQLite deletes can leave reusable space in the database, and its WAL can grow until a checkpoint. Monitor both `llmgw.db` and `llmgw.db-wal`.

Cache-read tokens are a subset of input tokens. Missing cache detail means the upstream did not report it; it is unknown, not zero. Cache totals and hit ratios therefore use only the cache-known subset.

### Analytics write failures

Usage analytics is best effort. Use it for operational reporting. Billing
and audit workflows need an independent source of record. The recorder
buffers events in memory and gives each batch of up to 64 records five
seconds to persist. On a write error or timeout it logs
`usage batch persistence failed`, reports a failure for each record in the
batch and continues with later batches. It does not retry that batch.
A process crash can also lose buffered events. Completed inference
responses remain unchanged.

Monitor increases in `llmgw_usage_persistence_failures_total` on each replica.
Check the log for the batch size, first and last request IDs and error.
Inspect database availability, connection pool waits and locks. The
`/readyz` endpoint returns HTTP 200 even when `components.analytics` is
`degraded`. Check the JSON body. A subsequent successful write clears the
writer failure state but cannot fill gaps in the journal, daily totals or
exports. A lost commit acknowledgement can also report a failure for data
that reached the database, so the counter cannot measure exact data loss.

### Analytics time zones and shared ranges

Usage analytics displays request timestamps, chart labels, chart data tables, and From/To inputs in the browser's time zone. The active IANA zone is shown in the labels and footer. Request timestamps keep millisecond precision and include the numeric UTC offset at that instant, so repeated local times remain distinguishable. Chart buckets and preset durations keep their existing UTC boundaries and duration semantics; they are not rebased to local calendar days.

Applying an edited local boundary converts it to an absolute UTC instant. Unchanged boundaries preserve their exact canonical timestamp strings, including seconds and nanoseconds, even though the editable fields show minutes. Editing one boundary preserves the other boundary's precision. Pagination, CSV links, and shared canonical range URLs retain those absolute UTC instants: opening the same link in different zones changes the display, not the selected interval. CSV exports and API timestamps remain UTC, as does stored usage data.

New or edited times skipped by a daylight-saving clock change are rejected. New or edited repeated times select the earlier occurrence; the effective offset is shown beside each input. An unchanged boundary already identifying the later occurrence retains that exact instant and its offset. For example, in `America/New_York`, a new `2026-11-01 01:30` selects `05:30Z` (UTC-04:00), while an existing `06:30Z` boundary remains the later `01:30` (UTC-05:00) unless edited.

Without JavaScript, or if time localization cannot initialize, analytics retains explicitly labeled UTC timestamps and UTC From/To interpretation. This fallback applies the minute-resolution values shown in its form. Other Admin pages continue to display UTC. On narrow screens, charts scroll horizontally to keep their labels readable.

## Metrics and logs

`GET /metrics` exposes request, decision, in-flight, pool/backend pressure, duration, queue wait, TTFT, circuit, failure/retry, and token-usage series under the `llmgw_*` namespace. The decision-focused contract is:

| Metric | Labels | Meaning |
|---|---|---|
| `llmgw_requests_total` | `client`, `model`, `priority_class`, `status_class` | Completed public requests. |
| `llmgw_requests_rejected_total` | `client`, `model`, `priority_class`, `reason` | Gateway-owned terminal rejections using the bounded decision vocabulary below. |
| `llmgw_request_duration_seconds` | `model`, `backend`, `priority_class`, `status_class` | End-to-end public request duration histogram. |
| `llmgw_requests_inflight` | `model`, `priority_class` | Requests admitted and currently in flight. |
| `llmgw_client_inflight` | `client`, `model`, `priority_class` | The same admitted work split by configured client. |
| `llmgw_pool_pressure` | `model` | Best eligible backend pressure used for pool admission. |
| `llmgw_pool_state` | `model`, `state` | One-hot `normal`, `busy`, `saturated`, `emergency`, or `unavailable` pool state. |
| `llmgw_backend_pressure` | `model`, `backend` | Smoothed backend pressure. |
| `llmgw_backend_selected_total` | `model`, `backend` | Backend leases selected by the gateway; an alternate retry lease counts again. |
| `llmgw_backend_circuit_state` | `model`, `backend` | Circuit encoding: unmanaged/unknown `-1`, closed `0`, open `1`, half-open `2`. |
| `llmgw_queue_wait_seconds` | `model`, `priority_class`, `outcome` | Gateway admission-to-first-selection or admission-to-terminal-rejection histogram. |

`llmgw_queue_wait_seconds` starts only after authentication, stable model resolution, policy/access validation, and payload rewriting. It ends when the first backend lease is selected (`outcome="selected"`) or admission/selection returns a gateway API error (`outcome="rejected"`). Pre-admission authentication, request-shape, and model-policy failures have no queue sample. A retry does not emit a second queue observation.

Rejection `reason` is deliberately independent of the public API error code:

| Decision reason | Public result |
|---|---|
| `pool_waiting_limit` | `429 gateway_overloaded` |
| `pool_inflight_limit` | `429 gateway_overloaded` |
| `pool_priority_reserve` | `429 gateway_overloaded` |
| `priority_concurrency_limit` | `429 gateway_overloaded` |
| `pool_unavailable` | `503 backend_unavailable` |
| `no_eligible_backend` | `503 backend_unavailable` |
| `gateway_backpressure` | `503 gateway_unavailable` |
| `model_not_allowed` | `403 model_not_allowed` |
| `invalid_request` | `400 invalid_request_error` |
| `invalid_api_key` | `401 invalid_api_key` |
| `upstream_failure` | `502 upstream_error` |
| `internal_error` | `500 internal_error` before a forwarding lifecycle can be established |

The public error envelopes remain compatible. Existing PromQL matching `reason="gateway_overloaded"` must migrate to `reason=~"pool_waiting_limit|pool_inflight_limit|pool_priority_reserve|priority_concurrency_limit"`.

Important capacity signals include:

- `llmgw_pool_pressure`
- `llmgw_pool_state`
- `llmgw_backend_pressure`
- `llmgw_backend_running_requests`
- `llmgw_backend_waiting_requests`
- `llmgw_backend_kv_cache_usage`
- `llmgw_backend_selected_total`
- `llmgw_backend_circuit_state`
- `llmgw_pool_gateway_inflight`
- `llmgw_pool_waiting_requests`
- `llmgw_pool_available_backends`
- `llmgw_queue_wait_seconds`

The five query expressions behind the four causal dashboard panels are:

```promql
max by (model) (llmgw_pool_pressure{model=~"$model"})
sum by (model, reason) (rate(llmgw_requests_rejected_total{model=~"$model",priority_class="background",reason=~"pool_waiting_limit|pool_inflight_limit|pool_priority_reserve|priority_concurrency_limit"}[$__rate_interval]))
histogram_quantile(0.95, sum by (model, le) (rate(llmgw_request_duration_seconds_bucket{model=~"$model",priority_class="high",status_class="2xx"}[$__rate_interval])))
histogram_quantile(0.95, sum by (model, le) (rate(llmgw_ttft_seconds_bucket{model=~"$model",priority_class="high"}[$__rate_interval])))
histogram_quantile(0.95, sum by (model, le) (rate(llmgw_queue_wait_seconds_bucket{model=~"$model",priority_class="high",outcome="selected"}[$__rate_interval])))
```

The rejection panel intentionally allowlists only gateway overload decisions that return HTTP 429. Every causal query retains `model`, so selecting `All` shows separate pool series instead of correlating pressure from one model with decisions or latency from another.

For a local GPU stack, add `compose.observability.yaml`, then open `http://127.0.0.1:3000/d/llmgw-gateway-decisions`. Prometheus listens on `127.0.0.1:9090`; both ports are configurable. The overlay defaults Grafana to `admin` / `admin`, which is acceptable only for a loopback development host and must be overridden elsewhere.

The gateway writes one JSON record per completed inference request to stderr. It includes correlation IDs, configured client/model policy, selected backend, pressure/state, status, `decisionReason`, `queueOutcome`, `queueWaitMs`, duration, TTFT, disconnect, and retry count. Bodies, prompts, generated text, authorization headers, and API-key secrets are never logged.

Metric labels are bounded to configured names and enums. Request IDs, key prefixes, URLs, prompts, and generated text are not labels. Current-topology gauges are removed when configured pools, backends, clients, or label identities disappear; historical counters and histograms remain queryable.

## Security boundary

- Keep vLLM endpoints on a private network; the gateway is the client-facing policy boundary.
- Terminate TLS and apply network allowlists at a trusted reverse proxy.
- Restrict Admin, metrics, and readiness endpoints to operator infrastructure.
- Admin credentials come from required environment variables; state-changing Admin requests also require CSRF protection.
- Client keys are stored only as a lookup prefix and `HMAC-SHA-256(server secret, full key)` digest.
- Upstream API keys are read only from named gateway environment variables and are never stored in SQLite.

The current release does not implement TLS, OIDC, RBAC, an audit log, or a secret manager. Those controls must be supplied by the deployment environment.

## PostgreSQL coordination operations

Tokenization uses its own shared budget and always fails closed when coordination is unavailable. The inference emergency caps described below do not admit utility requests.

In PostgreSQL mode, client/pool inflight, RPM, soft TPM, circuit generations, and half-open permits are global rather than process-local. `/readyz` remains HTTP 200 and reports degraded components through a transient database outage; `/coordination-readyz` is the strict database/compatibility/config/circuit gate. Normal and Background fail closed during an outage, while Critical and High use only configured per-replica emergency caps. Alert on coordination operation failures/latency, PostgreSQL pool saturation, renewal loss, pending completions, circuit-cache age/replay backlog, and compatible replica count. The full recovery sequence, failover durability boundary, and separate acknowledged-data-loss disaster-recovery procedure are in [PostgreSQL production profile](postgresql-production.md).

## Tokenization

Use a gateway-issued key and the public model name to tokenize a text prompt:

```sh
curl http://localhost:8080/tokenize \
  -H "Authorization: Bearer $GATEWAY_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"public-model","prompt":"Hello","add_special_tokens":false,"return_token_strs":true}'
```

For chat messages, include the chat formatting options required by your model:

```sh
curl http://localhost:8080/tokenize \
  -H "Authorization: Bearer $GATEWAY_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"public-model","messages":[{"role":"user","content":"Hello"}],"add_generation_prompt":true}'
```

`POST /tokenize` requires a gateway bearer key and an enabled, accessible public `model`. The gateway validates the JSON object/model, removes caller `priority`, translates the model, and preserves other fields. The selected upstream validates tokenizer-specific options. vLLM 0.28.0 supports `prompt` or `messages`, `add_special_tokens`, `return_token_strs`, and chat formatting options such as `add_generation_prompt`, `continue_final_message`, `chat_template`, `chat_template_kwargs`, and `tools`. Responses retain `count`, `tokens`, `max_model_len`, optional `token_strs`, and future upstream fields. The utility has no local tokenizer, `/v1/tokenize` alias, or `/detokenize` endpoint. Inference preflight is opt-in per pool.

| Setting | Default | Valid range |
| --- | --- | --- |
| `LLMGW_TOKENIZE_CLIENT_MAX_INFLIGHT` | `4` | 1–10,000 |
| `LLMGW_TOKENIZE_BACKEND_MAX_INFLIGHT` | `8` | 1–10,000 |
| `LLMGW_TOKENIZE_CLIENT_RPM` | `120` | 1–10,000,000 |
| `LLMGW_TOKENIZE_TIMEOUT` | `30s` | positive duration, at most 5m |

All keys/models belonging to one client share that client's utility limits. RPM uses a token bucket with burst `min(RPM,10)` and refill `RPM/60` per second. A successful admission spends one request even if upstream later fails; rejection spends nothing. Returned token counts do not debit inference TPM. Defaults are initial configurable values, not measured backend capacity.

PostgreSQL enforces client/backend budgets atomically across replicas. SQLite supports one replica and keeps this budget in memory. All replicas must use identical settings. Selection chooses the eligible backend with the fewest active utility leases, then lowest backend ID. Eligible means enabled, non-draining, healthy with a nonzero, non-future health timestamp no older than `HealthInterval * UnhealthyAfter + HealthTimeout`, and an available upstream secret. Health must come from a monitor worker matching the complete current backend configuration, including URL/revision; publishing a changed backend cannot reuse the previous worker's health. This identity check runs both before and after utility admission. GPU pressure, GPU metric freshness and inference circuit state do not determine utility eligibility. There is no queue, session affinity, inference circuit probe, or automatic retry.

Admission, upstream I/O and response delivery share the utility timeout. Leases expire after timeout plus 15 seconds, covering bounded gateway operations rather than guaranteeing remote computation stops on disconnect. Completion/cancellation/panic releases the lease; failed cleanup or a crashed replica may hold capacity until expiry. Receipt replay cannot allocate twice or charge RPM twice within the supported replay window. SQLite retains receipts for timeout plus 15 seconds (45s by default), measured from the later of acquisition and the operation's original start timestamp, and caps them at 65,536 **per client**, shared across that client's keys/models. A client exhausting its own receipt quota receives 503 without blocking other clients. Retained denials replay unchanged; after eviction, requests with the original timestamp outside the local replay window are rejected as stale instead of being admitted again. Active leases and expiry queues are tracked separately so a denial flood does not require scanning all retained receipts on every admission. PostgreSQL retains its durable 24h receipt window and periodic bounded cleanup. No request/response content or token IDs/strings are stored or logged.

Invalid JSON/model or an oversized body returns 400; authentication/access failures retain 401/403. Independent client concurrency, backend capacity and RPM rejection return 429 with `Retry-After`. Missing eligible backends or uncertain/unavailable coordination return 503. Transport failures return 502 and the utility deadline returns 504 before headers are committed; interrupted responses after commit are aborted. Upstream status/body, including unsupported `/tokenize`, are preserved. Responses use `Content-Type: application/json` and `X-Content-Type-Options: nosniff` so upstream HTML error pages cannot execute in browsers; body bytes are unchanged. Client disconnects are recorded as cancelled. API-key last-used metadata may update, but inference analytics, generation inflight/circuits, RPM/TPM and usage coverage do not change.

Utility telemetry uses `llmgw_tokenize_requests_total{model,backend,status}`, `llmgw_tokenize_duration_seconds{model,backend}`, `llmgw_tokenize_rejections_total{reason}`, and `llmgw_tokenize_coordination_available`. Configured model/backend labels are reconciled after deletion. Logs contain only safe completion metadata. Utility availability is reported independently; existing replica compatibility/recovery gates still apply.

Reverse proxies must forward root-level `/tokenize` to the gateway in addition to `/v1/*`. Apply any deployment prefix externally and remove it before gateway routing; no particular prefix is assumed.

**Rollout:** migration 000006 is additive. Drain requests and stop all old replicas, then deploy replicas with identical tokenization settings, wait for `/coordination-readyz` on each replica and inference readiness, then expose the new path. The policy fingerprint changes; mixed old/new readiness is not supported. Starting with v0.6.3, use automatic bounded startup waiting (`LLMGW_COORDINATION_STARTUP_WAIT_TIMEOUT=3m`) and graceful unregister with `LLMGW_COORDINATION_RESET_ON_START=false`. A single owning Kubernetes Deployment can automate the stop/start with `Recreate`; configure startup probes and shutdown/rollout budgets for downtime and TTL fallback. v0.6.2 does not unregister, so an upgrade with a changed fingerprint waits for its TTL. See [automatic coordination upgrades](postgresql-production.md#automatic-coordination-upgrades); force reset remains an emergency option after all old processes stop. To roll back, drain utility requests first and stop incompatible replicas before starting the old binary. The down migration refuses active utility leases.

**Real-vLLM acceptance:** the opt-in smoke suite additionally compares gateway and direct-backend tokenization when `LLMGW_E2E_TOKENIZE_BACKEND_URL` and `LLMGW_E2E_TOKENIZE_UPSTREAM_MODEL` are set (optional direct credential: `LLMGW_E2E_TOKENIZE_BACKEND_KEY`). It checks prompt/chat formatting, special-token options and optional token strings without retaining response bodies. Run `LLMGW_E2E_MODE=smoke make test-real-vllm` with the existing smoke credentials/model configuration. A skipped comparison is not compatibility evidence.

## Request size admission

Enable request size admission per model pool after qualifying its estimator against every serving backend. An enabled pool requires an estimation profile, input and output maxima, an output default, and an outstanding token budget. The gateway applies the lowest positive pool, class, and client size maximum. It chooses an omitted output allowance from the client, class, or pool in that order and caps the default at the effective output maximum. New requests to disabled pools skip estimation and do not consume the client budget shared by enabled pools. Existing reservations continue until completion or expiry.

A reservation is the estimated input plus the output allowance, multiplied by the number of generations and adjusted for prompt batches. Capacity is held through streaming, upstream retries, and completion or expiry. A 429 `token_budget_exhausted` means either the pool or client lacks token headroom. A High/Critical slot reserve provides request slots only. Those classes still need available tokens. Actual usage, when reported and valid, feeds the existing soft TPM limit. Missing usage stays unknown while the full reservation is released.

Normal estimation shares client RPM and concurrency and backend concurrency with public `/tokenize`. Provision those limits for both workloads, including a utility call for each prompt in a batch. Compare `llmgw_tokenize_rejections_total` and preflight duration with token-budget rejections during calibration. `LLMGW_ADMISSION_ESTIMATE_TIMEOUT` bounds the entire preflight. Each normal tokenizer call also honors `LLMGW_TOKENIZE_TIMEOUT`. `LLMGW_ADMISSION_ESTIMATE_MAX_RESPONSE_BYTES` caps tokenizer responses. Qualify supported inputs and templates with the pinned model, tokenizer, and vLLM build. If opting into `utf8_bytes`, calibrate its positive overhead against actual counts for Unicode, chat templates, tools, and history. Use the `reject` policy until the profile is qualified.

To enable a live pool, stop sending it new requests and let active legacy leases drain across replicas. With active legacy leases, a newly enabled pool returns retryable 503 `token_policy_transition`. During a recoverable coordination outage, High and Critical may still use the configured replica-local emergency caps. Each enabled pool also has a per-replica emergency token budget. A zero override inherits the pool cap. Emergency estimation uses independent local client/backend concurrency and client RPM with burst one. Emergency reservations stay local through recovery, so shared and emergency outstanding work can overlap.

Monitor `llmgw_admission_outstanding_tokens{pool_id,mode}` and the `llmgw_admission_*` histograms and counters for estimated, reserved and actual tokens, preflight latency, unknown usage, underestimates, and budget rejection scope. The PostgreSQL normal gauge reflects the latest sampled shared state. Use a single fresh sample or deduplicate by pool across replicas. Sum emergency samples across replicas when measuring local reservations in aggregate. The lifecycle event counter is best effort across database or process failures. Use the gauge and coordinator state to reconcile outstanding capacity.

## Best-effort usage recording

Open responses no longer reserve analytics capacity. Each replica queues up to
1,024 completed records and writes batches of up to 64. Inference continues
when the queue fills or intake closes. Check `llmgw_usage_dropped_total`
by reason (`queue_full` or `closed`) and compare `llmgw_usage_queue_depth`
with `llmgw_usage_queue_capacity`. Drops alone do not change readiness.
Failed writes increment `llmgw_usage_persistence_failures_total`. Writer and
cleanup failures degrade analytics health until the affected worker succeeds.
A parse failure can leave token counts unknown in a recorded request.

Crashes and forced shutdowns can lose buffered records without a counter update.
Recovery cannot reconstruct missing records. Totals, charts, CSV exports and
cost estimates can have gaps even after health recovers. Drain HTTP before
shutdown. Older replicas can still block and lack the drop counters.

### Analytics dashboard and export limits

“Reports and CSV exports are best effort and may be incomplete.” The warning
counts drops and records in failed writes since this replica started, across
all filters. A failed write may have committed. Other replicas and earlier
processes can have different counts. Retention limits detail independently.
Interactive queries have 30 seconds and CSV generation has two minutes or
the remaining request deadline, whichever is shorter. Local filesystem calls
may run longer. Two export slots per handler cover spooling and download.
Delivery uses the original request context after releasing database resources.

For one deployment alert on `sum(increase(llmgw_usage_dropped_total[5m])) > 0`
and separately on `sum(increase(llmgw_usage_persistence_failures_total[5m])) > 0`.
Scope both selectors by deployment for shared monitoring. Alert when
`llmgw_usage_queue_depth / llmgw_usage_queue_capacity > 0.8` lasts five minutes.
Canary on a compatible schema and compare Critical latency and counters per
replica before expanding. Follow the schema 8 maintenance procedure separately.

### Inference compression and token accounting

Chat Completions, Completions and Responses request `Accept-Encoding: identity`
on every upstream attempt, including retries. This lets the gateway inspect
usage without buffering or decompressing generated output. Allow extra
network bandwidth. Request body encoding and tokenization are unchanged.

Clients that exclude identity (for example `gzip, identity;q=0` or `*;q=0`)
receive HTTP 406 after request validation and before admission. Remove the
exclusion or send `gzip, identity;q=1`. A plain `gzip` preference works.
If an upstream still encodes its response, the gateway forwards the bytes
and encoding unchanged. Usage remains unknown. Check
`llmgw_usage_unsupported_encoding_total` and disable response compression
in the upstream or intervening proxy.

The JSON inspector allows 256 nesting levels and captures at most 65,536
bytes per usage object, including braces. SSE events can be larger. Only
complete events count. A non-null top-level usage takes precedence over
`response.usage` in a `response.completed` event. Malformed, truncated or
oversized authoritative data clears earlier counts. A later valid event
can restore them. Invalid cache details alone leave input and output intact.

Completion logs pair `usageDiagnostic` with `usageAvailable` on warnings.
For example, `usage_too_large` with available usage indicates recovery.
Compare `llmgw_usage_parse_failures_total` by format with
`llmgw_coordination_missing_usage_total` for unavailable accounting and
`llmgw_usage_persistence_failures_total` for failed writes. Missing usage
alone produces no parsing warning. Unknown usage releases the reservation
without charging an estimate. Compare usage coverage and soft TPM rejections
by replica version during rollout. Corrected counts can increase reported
TPM and cause limits to be reached sooner.
