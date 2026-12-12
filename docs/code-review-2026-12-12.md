# Code and product review — 2026-12-12

Reviewed commit: [`7de3bbf`](https://github.com/rislanov/vllm-priority-gateway/commit/7de3bbf7c794dcf2475f2146a75f19415a2b529c) on `main` ("Configure retries after upstream response-header timeouts (#58)"), on top of v0.7.0.

The review covers the product (positioning, policy model, defaults, competitive position) and the code on the inference request path: HTTP handling, authentication, admission, PostgreSQL coordination, recovery, routing, proxying, usage inspection, analytics, the registry, monitoring, configuration, the Admin surface, and CI/release. It ends with a phased plan.

**Verification status: every finding below comes from reading the source. None was reproduced with a running gateway.** The method and its limits are under [Method and limitations](#method-and-limitations). Where a finding depends on load or timing, its acceptance criteria name the measurement that would confirm or refute it.

Permalinks point at the reviewed commit. Line numbers refer to that commit.

## Contents

- [Summary](#summary)
- [Product review](#product-review)
- [Status of the 2026-09-05 review](#status-of-the-2026-09-05-review)
- [Findings: P1](#findings-p1)
- [Findings: P2](#findings-p2)
- [Findings: P3](#findings-p3)
- [Code health and engineering practice](#code-health-and-engineering-practice)
- [Recommended plan](#recommended-plan)
- [Method and limitations](#method-and-limitations)

## Summary

The product has a clear, defensible idea. It admits or rejects work by priority, based on live signals from vLLM itself: waiting requests, KV-cache usage, and running requests. Clients only change their base URL. The documentation is unusually honest and backed by real-GPU evidence. Operational surfaces (readiness split, decision-reason metrics, Grafana dashboard, drain, circuits) are mature for a 0.x project, and test discipline is strong.

The main risk is that **infrastructure around the core decision can itself defeat the core promise**: keeping High traffic admitted while lower-priority work is shed. Four mechanisms do this under realistic conditions:

1. The analytics recorder is a hidden, priority-blind global concurrency limit, and a slow analytics store throttles inference (F1).
2. In PostgreSQL mode, rejecting a request costs about as much as admitting one and contends for the same per-pool row lock. Shedding traffic therefore slows the admission of protected traffic (F2).
3. A single 500 ms coordination timeout puts a replica into emergency mode, where High is capped at 2 concurrent requests per replica (F3).
4. Default upstream timeouts fail every non-streaming request longer than 30 s, after spending GPU time on two backends (F4).

The PostgreSQL profile, where most of the complexity lives, is not exercised in CI (F5).

| ID | Sev | Area | Finding | Effort |
|---|---|---|---|---|
| F1 | P1 | Analytics / data plane | Analytics recorder holds a slot per in-flight request: a hidden 1024 cap per replica, priority-blind, unbounded wait; a slow store throttles inference to about 13 req/s | S–M |
| F2 | P1 | PostgreSQL admission | Rejections run the full locked, synchronously committed transaction (including `EffectiveLimit == 0`); up to 7 round trips hold the per-pool row lock; an extra aggregate query runs after each Acquire, Renew and Complete | M |
| F3 | P1 | Recovery | One coordination timeout puts the replica into emergency mode, with High capped at 2 per replica until a 6-step barrier passes | M |
| F4 | P1 | Proxy defaults | 30 s response-header timeout plus one retry on another backend fails long non-streaming requests and doubles GPU work | S |
| F5 | P1 | CI | PostgreSQL coordination and store (about 4k LOC) are not tested in CI; no static analysis or vulnerability scanning | S |
| F6 | P2 | Routing | Least-pressure routing on 1 s / 4 s EWMA data herds bursts onto one backend; live in-flight only breaks ties | S |
| F7 | P2 | API compatibility | Forced `stream_options.include_usage` adds an unrequested usage chunk with empty `choices` to client streams | S |
| F8 | P2 | Concurrency | Registry publication lock is held across PostgreSQL admission; `MarkKeyUsed` write-locks it about once per minute per active key | S–M |
| F9 | P2 | Performance | Request JSON parsed and re-encoded up to 4 times before admission; every SSE event fully decoded | S |
| F10 | P2 | API compatibility | Request-size admission rejects any field outside a fixed allow-list (`parallel_tool_calls`, `reasoning_effort`, guided-decoding fields, …) | S |
| F11 | P2 | Configuration | Watcher reload path in PostgreSQL mode is not serialized with Admin publication (residual of 2026-09-05 #2) | S |
| F12 | P2 | Security | `LISTEN` connections authenticate with the migration (schema-owner) role | S |
| F13 | P2 | Analytics | Raw per-request rows kept 90 days and aggregated on read; rollups exist only on an unmerged PostgreSQL branch | M |
| F14 | P3 | Security | Admin UI/API and `/metrics` share the public listener; the admin CSRF cookie never sets `Secure` | S |
| F15 | P3 | Product | Fixed `Retry-After: 2` without jitter synchronizes retries; OpenAI SDKs amplify them | S |
| F16 | P3 | Usage accounting | SSE events over 64 KiB and compressed upstream bodies silently disable usage capture | S |
| F17 | P3 | Supply chain | Releases have checksums but no signature, provenance attestation or SBOM | S |
| F18 | P3 | Repository hygiene | Untracked local artifacts; tool-specific agent instructions and internal agent plans in the public tree | S |

Severity: **P1** can break the product promise (High isolation or availability) under realistic conditions, or is a major verification gap. **P2** is a bounded correctness, performance or compatibility problem. **P3** is hardening or hygiene.

## Product review

### What works

- **Narrow, real problem.** Shared self-hosted vLLM clusters running production, interactive and batch traffic need admission by priority. Generic API gateways count RPM/TPM; this gateway reads `num_requests_waiting`, `kv_cache_usage_perc` and running requests from each vLLM instance and sheds lower classes when the pool saturates. That is the right signal for GPU contention.
- **Drop-in adoption.** OpenAI-compatible endpoints (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/models`), gateway-issued keys, a base-URL change. Server-side priority: client `priority` fields and `X-Vllm-Priority` headers are stripped and replaced with stored policy.
- **Useful client affordances.** `/v1/load` lets batch clients poll before submitting. Session affinity via `X-LLM-Session-Id` and recognized agent session headers preserves prefix-cache locality without inspecting prompts.
- **Honest, evidence-backed documentation.** The README states what is *not* claimed ("does not present saturated GPU latency as stable"). [acceptance-evidence.md](acceptance-evidence.md) maps claims to tests and recorded real-GPU runs, including failed measurements. This is rare and valuable.
- **Operational maturity.** Readiness is split into `/healthz`, `/readyz`, `/inference-readyz` and `/coordination-readyz`. Metrics carry precise decision reasons, and a provisioned "Gateway Decisions" dashboard shows the pressure → shed → admitted causal chain. Backends support drain/resume. Circuit breakers are coordinated across replicas. The image is a scratch image running as non-root, releases ship SHA256SUMS, and GitHub Actions are pinned by SHA.
- **Privacy by design.** Analytics are metadata only; prompts and completions are never stored.

### What does not work, or works against the product

**1. "Lightweight" no longer describes the system.** About 22k lines of non-test Go, 62 `LLMGW_*` environment variables, and a multi-replica coordination layer with contract versions, policy fingerprints, recovery barriers, emergency budgets, replayable circuit failures and token reservations. The core policy is small; the machinery around it is not:

| Area | Non-test LOC | Test LOC |
|---|---:|---:|
| `internal/coordination` | 5,716 | 3,033 |
| `internal/store` | 3,262 | 2,491 |
| `internal/gateway` | 1,997 | 4,164 |
| `internal/httpapi` | 1,717 | 3,850 |
| `internal/proxy` | 1,324 | 1,759 |
| `internal/observability` | 1,235 | 878 |
| `internal/monitor` | 1,050 | 1,580 |
| `cmd/gateway` | 943 | 2,361 |
| `internal/admission` + `internal/routing` + `internal/pressure` (the core policy) | **960** | 578 |
| `tests/` (integration, e2e, postgres, browser) | — | 11,854 |

Most P1 findings live in that machinery, not in the policy. The single-replica SQLite profile delivers almost all of the product value at a fraction of the operational risk. It should be the primary story, with PostgreSQL as an advanced profile that has its own SLOs and test gates.

**2. The policy model protects less than it appears to.** [`EffectiveLimit`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/admission/policy.go#L9-L22) scales each *client's* `MaxConcurrency` by a fixed fraction matrix:

- **Fractions are per client, not per class.** Ten Background clients with `MaxConcurrency=8` keep 40 concurrent requests in `busy`. Protection scales with the number of low-priority clients. Only `HighPriorityReserve` gives aggregate, class-level protection.
- **Small limits floor to zero.** `MaxConcurrency=1` becomes 0 for Background in `busy` and for High in `emergency`.
- **The matrix is hard-coded.** Operators cannot tune it per pool.
- **The pool state follows the least-loaded backend.** One idle backend keeps the pool `normal` while the others saturate. This is consistent with least-pressure routing, but operators should know it.

**3. Rejection is the only tool.** There is no gateway queue: overload returns 429 immediately, with a fixed `Retry-After: 2` (F15). Interactive High traffic does not want to queue, but a short bounded wait for High/Critical (hundreds of milliseconds) would absorb transient spikes that currently become errors. Competing schedulers now queue by priority (see below).

**4. Defaults are tuned for interactive streaming, not for the batch workloads the product targets.** Background and batch jobs are typically non-streaming and long; F4 makes them fail by default.

**5. Rolling upgrades are still stop-the-world for contract or schema changes.** [AGENTS.md](../AGENTS.md) and [coordination-compatibility.md](coordination-compatibility.md) acknowledge this. Migrations run on every start, and a newer schema version stops older binaries from starting, so rollback requires care. This matters for adoption in teams that deploy continuously.

**6. Static backend registration blocks Kubernetes adoption.** Pressure is per vLLM instance, so each pod must be registered individually; a Kubernetes Service cannot be one backend. For Kubernetes users this is a hard operational blocker. For bare-metal, Docker-host and Slurm users it is fine.

### Competitive position

The local comparison note (`docs/gateway-comparison-2026-09-30.ru.md`, not committed) compares the gateway with LiteLLM and Bifrost. Those are API gateways; they are not the closest alternatives. The closest are inference schedulers that read vLLM state:

- **llm-d and the Kubernetes Gateway API Inference Extension.** The Endpoint Picker's flow control holds requests in a central queue and dispatches them by `InferenceObjective` priority and fairness when capacity is short ([flow control guide](https://gateway-api-inference-extension.sigs.k8s.io/guides/flow-control/); [Red Hat on llm-d flow control, Aug 2026](https://developers.redhat.com/articles/2026/08/27/llm-d-flow-control-priority-queuing-for-shared-gpu-inference)). llm-d also routes on prefix-cache contents using vLLM KV-cache events, not only on session affinity ([vLLM docs: llm-d](https://docs.vllm.ai/en/stable/deployment/integrations/llm-d/)).
- **vLLM Router.** A Rust load balancer from the vLLM project with consistent-hash session affinity and prefill/decode-disaggregation support ([announcement](https://vllm.ai/blog/2025-12-13-vllm-router-release)).

These projects are Kubernetes-native and far broader. The gateway's defensible position is the opposite:

- existing vLLM servers;
- no Kubernetes required;
- one binary;
- server-side client policy with keys, ACLs and limits, which inference schedulers mostly leave to an outer gateway;
- an Admin UI and analytics out of the box.

The comparison and the README should say this explicitly, and the roadmap should avoid chasing llm-d's feature set.

### Product recommendations

1. **Positioning.** Lead with "priority admission for vLLM fleets outside Kubernetes (or without llm-d)", SQLite single-replica first. Rename or qualify "lightweight", or make the lightweight path visibly separate from the PostgreSQL profile.
2. **Policy.** Add class-level shares per pool (for example, Background may use at most X% of pool concurrency when `busy`), alongside or instead of per-client fractions. Make the fraction matrix configurable per pool. Round small limits up for High/Critical.
3. **Short priority queue.** An optional bounded wait (for example, up to 500 ms) for High/Critical before rejecting, with queue-wait metrics. The `llmgw_queue_wait_seconds` plumbing already exists.
4. **Batch-friendly defaults.** See F4 and F15. Document a "batch client" recipe: non-streaming timeouts, `/v1/load` polling, jittered retries.
5. **Kubernetes story.** Either backend discovery from DNS SRV / headless Services / EndpointSlices, or an explicit statement that Kubernetes users should use llm-d/GIE and can put this gateway in front for client policy.
6. **Update the competitive comparison** with llm-d/GIE and vLLM Router, and commit it.

## Status of the 2026-09-05 review

| # | Finding (2026-09-05) | Status | Evidence |
|---|---|---|---|
| 1 | Broken upstream stream finished as a clean response | **Fixed** | [`public.go#L169-L171`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/public.go#L169-L171) aborts with `http.ErrAbortHandler`; chi's `Recoverer` re-panics it |
| 2 | A stale publication could roll back runtime backends | **Partially fixed** | Admin mutations are serialized by `publishMu` ([`admin.go#L473-L501`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/admin.go#L473-L501)); the PostgreSQL watcher path is not (F11) |
| 3 | Revoked key admitted after waiting | **Fixed** | Identity re-resolved after the recorder wait ([`forward.go#L324-L343`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward.go#L324-L343)) and before each backend selection ([`forward.go#L206-L210`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward.go#L206-L210)) |
| 4 | Backend in-flight count lost on worker replacement | **Fixed** | `backendInflight` is owned by `Manager`, not by the replaceable worker ([`manager.go#L148-L160`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/monitor/manager.go#L148-L160)) |
| 5 | SQLite deferred-transaction upgrade conflict | **Fixed (workaround)** | Write-first `UPDATE … SET id = id` ([`clients.go#L71`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/store/clients.go#L71)); `_txlock=immediate` in the DSN would remove the need for this per-statement idiom |
| 6 | First form submission after direct navigation got 403 | **Fixed** | Token passed through request context ([`admin_auth.go#L83`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/admin_auth.go#L83), [`#L142-L147`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/admin_auth.go#L142-L147)) |

## Findings: P1

### F1. The analytics recorder is a hidden global concurrency limit, and a slow analytics store throttles inference

**Locations**

- Capacity and write timeout: [`analytics/recorder.go#L14-L18`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/analytics/recorder.go#L14-L18)
- Blocking reservation: [`recorder.go#L132-L180`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/analytics/recorder.go#L132-L180), wait at [`#L146-L152`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/analytics/recorder.go#L146-L152)
- Permit released only when the writer dequeues: [`recorder.go#L296-L311`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/analytics/recorder.go#L296-L311); flush bounded at 5 s per batch: [`#L344-L371`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/analytics/recorder.go#L344-L371)
- Reserved before admission: [`gateway/forward.go#L310-L323`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward.go#L310-L323); released only when the handler returns: [`httpapi/public.go#L131-L132`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/public.go#L131-L132)
- Writes and Admin reads share the 4-connection analytics pool: [`store/postgres/analytics.go#L16`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/store/postgres/analytics.go#L16-L35), [`#L144-L150`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/store/postgres/analytics.go#L144-L150); CSV export runs on the request context with no timeout: [`httpapi/analytics.go#L258`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/analytics.go#L258); pool size [`config.go#L131`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/config/config.go#L131)

**Mechanism.** Every forwarded request reserves one of 1,024 recorder permits right after parsing and *before* admission. It holds the permit for the whole request, including a stream lasting minutes. The permit returns only after the handler finishes, the record is enqueued, and the writer goroutine dequeues it.

**Failure scenario A — hidden ceiling.** One replica fronts a cluster able to run more than 1,024 concurrent sequences (for example, 8 vLLM instances × `max-num-seqs` 256). Request 1,025 blocks inside `ReserveResponseComplete` until another request finishes or its own client gives up:

- the wait ignores priority, so Critical waits behind Background;
- the wait happens before `admissionStarted`, so `llmgw_queue_wait_seconds` and the decision metrics do not show it;
- no metric exposes permit occupancy;
- the request gets neither a 429 nor a 503, only latency.

**Failure scenario B — analytics stalls inference.** Analytics storage becomes slow but stays reachable. Examples: a network partition without RST; all 4 analytics connections held by Admin analytics queries or slow CSV-export downloads; lock waits from retention `DELETE`s. Each `InsertUsageBatch` then waits up to 5 s for 64 records, so permits are released at about 64 / 5 s ≈ 13 per second. Once 1,024 permits are held, **all new inference requests on the replica wait**. An operator downloading a large CSV can, in principle, degrade inference. Storage that fails fast (connection refused) drains quickly; the hazard is storage that hangs.

**Root cause.** The design guarantees that every admitted request gets exactly one analytics record by reserving queue capacity up front. That is a reasonable property for billing. For metadata analytics in a component whose job is protecting inference, it couples the data plane to a non-critical store.

**Fix plan**

- [ ] Make analytics lossy and measured. Allocate the queue slot at completion with a non-blocking send. When the queue is full, drop the record and increment a new `llmgw_analytics_records_dropped_total{reason}`. Never block a request on analytics.
- [ ] If exactly-once recording must stay for some deployments, make it opt-in. Bound the wait (for example, 50 ms), never apply it to High/Critical, and run it after admission so rejected requests do not consume permits.
- [ ] Give the writer its own connection (or pool) so Admin analytics reads cannot starve writes. Add `statement_timeout` to Admin analytics queries and an overall deadline to CSV export.
- [ ] Export gauges for recorder queue depth and permit occupancy; alert on sustained occupancy.

**Compatibility.** Process-local only. No coordination-contract, fingerprint or schema impact.

**Acceptance criteria**

- With `InsertUsageBatch` blocked indefinitely (a test double), inference throughput and admission decisions are unchanged, the drop counter increases, and `/readyz` reports `analytics: degraded`.
- With more than 1,024 concurrent long streams on one replica, request 1,025 and later are admitted or rejected purely by policy.
- CSV export of a large range cannot hold an analytics connection beyond its deadline.

### F2. PostgreSQL admission: rejections are as expensive as admissions, and both serialize on the per-pool row lock

**Locations**

- Client limit computed locally but not checked locally: [`gateway/forward_admission.go#L17`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward_admission.go#L17), request built at [`#L42-L51`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward_admission.go#L42-L51), sent at [`#L264-L274`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward_admission.go#L264-L274)
- Transaction: [`coordination/postgres/admission.go#L160-L325`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L160-L325)
  - synchronous `admission_operations` insert: [`#L168-L170`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L168-L170)
  - pool lock: [`#L206`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L206)
  - limit checked after locking: [`#L262`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L262)
  - rate refill: 2 statements per rate kind ([`#L280-L297`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L280-L297), [`#L428-L452`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L428-L452))
  - rejections retained 24 h: [`#L416`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L405-L421)
- Aggregate `RefreshInflight` after every Acquire, Renew and Complete: [`#L157`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L141-L158), [`#L480`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L480), [`#L608`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L608); query at [`#L55-L101`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/admission.go#L55-L101)
- Tokenizer preflight runs before admission: [`forward_admission.go#L37`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward_admission.go#L37)
- Performance evidence uses parallelism 1: [`acceptance-evidence.md#L52`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/docs/acceptance-evidence.md?plain=1#L52), [`#L184`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/docs/acceptance-evidence.md?plain=1#L184)

**Mechanism.** Every PostgreSQL admission, *including requests that will certainly be rejected*, runs one synchronous-commit transaction:

1. Insert a pending `admission_operations` row.
2. Lock the pool scope row and the client scope row (`FOR UPDATE`), read the configuration, lock the rate rows, and count active leases. This is sent as one batch.
3. Only then compare `EffectiveClientLimit <= 0`, the pool limit and the reserve.
4. On admit: up to 4 more statements for TPM/RPM refill and debit, a write batch, and `COMMIT`. On reject: an `UPDATE` that keeps the row for 24 h, then `COMMIT`.

The per-pool lock is held from step 2 until commit. That is 2 round trips plus fsync for a rejection, and up to 7 round trips plus fsync for an admission, during which **every other admission for the same pool on every replica waits**. After commit, `RefreshInflight` runs `count(*) … GROUP BY pool_id` over all active leases. A request in PostgreSQL mode also does a circuit read on backend acquisition, a circuit completion, and a lease completion followed by another `RefreshInflight`.

**Failure scenario.** The pool enters `saturated`, so Background clients get `EffectiveLimit = 0`. Batch workers (often hundreds) retry every 2 s, and OpenAI SDKs retry 429s automatically (F15). Each retry:

- triggers a `/tokenize` call to a vLLM backend when request-size admission is enabled;
- runs a locked, synchronously committed transaction;
- writes a row retained for 24 h (hundreds of rejections per second become tens of millions of rows per day).

High admissions queue behind these rejections on the same pool lock. When the queue exceeds the 500 ms coordination timeout, F3 starts. **The more traffic is shed, the slower and less reliable the admission of protected traffic becomes.**

**Why tests did not catch it.** The PostgreSQL performance gates measure added latency at parallelism 1 on loopback. Lock contention and rejection-heavy mixes were not measured.

**Fix plan**

- [ ] Local short-circuit: if `EffectiveLimit == 0`, reject immediately without PostgreSQL and without tokenizer preflight. This changes only *where* a certain rejection is decided; the shared database would reject the same request.
- [ ] Local pre-checks that are safe to approximate: reject early when the replica's latest sampled pool or client counts already exceed the limit by a margin. The authoritative check stays in PostgreSQL.
- [ ] Move `RefreshInflight` off the hot path: a periodic refresh (for example, every 250 ms) plus updates from the transaction's own counts.
- [ ] Shorten the locked section. Move the rate refill into one statement (`UPDATE … RETURNING` with the refill arithmetic in SQL), and fold the rejection `UPDATE` into the decision statement.
- [ ] Re-evaluate persisting rejected operations. If it exists for replay of unknown outcomes, retain rejections for minutes, not 24 h, or record them only when the commit outcome was unknown.
- [ ] Add a contention benchmark: 2–4 replicas, parallelism 64–256, 80% Background rejections plus 20% High admissions, with a cross-host database (≥0.5 ms RTT). Report High admission p50/p99 and the coordination timeout rate. Make it a release gate for the PostgreSQL profile.

**Compatibility.** The short-circuit, local pre-checks and periodic refresh are process-local. Changing which operations are persisted, or their retention, touches shared replay semantics. Per [coordination-compatibility.md](coordination-compatibility.md) it needs a mixed-version analysis (old processes may read `admission_operations` for replay) and must not change the policy fingerprint.

**Acceptance criteria**

- In the contention benchmark, High admission p99 with 80% Background rejection load stays within 2× the unloaded p99, and no coordination timeouts occur.
- Background requests rejected with `EffectiveLimit == 0` perform zero database statements and zero tokenizer calls.

### F3. One coordination timeout puts the replica into emergency mode, with High capped at 2 per replica

**Locations**

- Any non-caller timeout marks the coordinator unavailable: [`coordination/postgres/failure_observer.go#L19-L37`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/postgres/failure_observer.go#L19-L37), [`coordination/errors.go#L12-L18`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/errors.go#L12-L18)
- Defaults (500 ms timeout; emergency caps Critical 4, High 2): [`config.go#L134-L140`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/config/config.go#L134-L140)
- Emergency path for all requests while not ready: [`forward_admission.go#L52-L71`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward_admission.go#L52-L71); class caps: [`coordination/emergency.go#L133-L151`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/emergency.go#L133-L151)
- Readiness and recovery loop: [`cmd/gateway/application.go#L502-L533`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L502-L533), [`#L576-L587`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L576-L587); six-step barrier: [`coordination/recovery.go#L100-L147`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/coordination/recovery.go#L100-L147)

**Mechanism.** Admission, circuit acquisition and circuit completion each run under the 500 ms `LLMGW_COORDINATION_TIMEOUT`. If the timeout expires and the caller's own context is still alive, `recordCoordinationError` marks the coordinator unavailable and reports to the `RecoveryManager`, which becomes `degraded`. While degraded, `coordinationReady()` is false, and **every** request on the replica takes the emergency path:

- Normal and Background receive 503;
- Critical is limited to 4 concurrent requests per replica, High to 2.

Recovery runs at most once per `MetricsInterval` (1 s) and needs six sequential steps to succeed: ping, fingerprint, configuration reload, lease reconcile, failure replay, circuit refresh.

**Failure scenario.**

1. A burst, or F2's rejection load, makes one admission wait more than 500 ms on the pool lock.
2. Alternatively, the database has a short failover, checkpoint stall or autovacuum spike.
3. The replica flips to emergency mode for at least about 1 s, often several seconds.
4. On a replica serving 50 concurrent High requests, 48 of the next arrivals are rejected.
5. Under sustained contention this repeats, so the replica oscillates.

The intent (fail safe when shared state is uncertain) is right. The trigger is too sensitive: one slow statement is treated like losing the database.

**Fix plan**

- [ ] Hysteresis: become degraded only after N consecutive failures or an error rate over a short window. Do not degrade on a single timeout.
- [ ] Separate a contended lock from a lost connection. Set `lock_timeout` (and `statement_timeout`) below the coordination timeout. Treat a lock timeout as a per-request 503 or 429 with a distinct reason, not as coordinator unavailability.
- [ ] Size emergency caps from normal policy (for example, a fraction of each client's `MaxConcurrency`, or of the pool limit divided by the expected replica count) instead of fixed 4/2. At minimum, document the per-replica semantics prominently.
- [ ] Run the cheap recovery steps first and let admission resume after ping plus fingerprint plus lease reconcile, with circuit refresh and replay completing asynchronously, if the safety argument allows it.
- [ ] Metrics: time spent in degraded mode, transitions, and the triggering operation.

**Compatibility.** Hysteresis and emergency sizing are process-local. Do not add new settings to the serialized `ReplicaPolicy` ([AGENTS.md](../AGENTS.md)); keep them outside the fingerprint.

**Acceptance criteria**

- Injecting one 600 ms admission delay does not change readiness or emergency counters.
- A 2 s database outage still enters emergency mode and recovers.
- In the F2 contention benchmark, the replica never enters emergency mode.

### F4. Default upstream timeouts fail long non-streaming requests and double GPU work

**Locations**

- Defaults 30 s and 1 retry: [`config.go#L170-L171`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/config/config.go#L170-L171)
- One transport-wide timeout: [`application.go#L211-L217`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L211-L217)
- Retry decision: [`proxy/proxy.go#L161-L173`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/proxy/proxy.go#L161-L173), [`#L198-L212`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/proxy/proxy.go#L198-L212)
- The project's own runbook raises the timeout: [`real-vllm-priority-e2e.md#L292`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/docs/real-vllm-priority-e2e.md?plain=1#L292); README workaround at [`README.md#L167`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/README.md?plain=1#L167)

**Mechanism.** vLLM's OpenAI-compatible server sends a non-streaming response only after generation finishes, so response headers arrive at the end. `ResponseHeaderTimeout` (30 s) applies to every attempt, and a header timeout allows `LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES` (default 1) further attempts on other backends.

**Failure scenario.** A non-streaming batch or eval request needs 40 s, for example 2,000 output tokens at 50 tok/s. This is typical for Background workloads and for reasoning models.

1. After 30 s the gateway times out and closes the connection.
2. It resends the request to a second backend, which starts from zero.
3. After 30 more seconds the client gets 502.
4. The first backend's work is lost (if vLLM aborts on disconnect) or keeps running wasted (if it does not).

The request can *never* succeed with the defaults. The README documents the workaround, but the default is wrong for the product's own target workload. The repeated attempt is also a non-idempotent POST.

**Fix plan**

- [ ] Split timeouts: `LLMGW_STREAM_RESPONSE_HEADER_TIMEOUT` (30 s is reasonable: SSE headers arrive immediately) and `LLMGW_NONSTREAM_RESPONSE_HEADER_TIMEOUT` (default off or 10 min). Decide per request from `stream` (already parsed in `forceStreamingUsage`). Use per-request deadlines instead of the transport-wide `ResponseHeaderTimeout`.
- [ ] Do not retry non-streaming requests after a header timeout by default. Keep retries for connection-level failures before the request was sent.
- [ ] Document the batch-client recipe (see Product recommendations).

**Compatibility.** Process-local.

**Acceptance criteria**

- With fake vLLM delaying a non-streaming response by 45 s, the default configuration returns 200 after about 45 s and sends exactly one upstream request.
- A streaming request with no headers for 30 s still fails over once.

### F5. The PostgreSQL profile is not tested in CI, and CI has no static analysis or vulnerability scanning

**Locations**

- [`.github/workflows/ci.yml`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/.github/workflows/ci.yml): jobs unit, race, vet, build, docker, browser
- [`postgresql-production.md#L300`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/docs/postgresql-production.md?plain=1#L300): "None of these opt-in tests run in default CI"
- Tests skip without `LLMGW_POSTGRES_TEST_DSN`, for example [`tests/postgres/migration_startup_test.go#L21-L23`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/tests/postgres/migration_startup_test.go#L21-L23)

**Problem.** `internal/coordination/postgres` (about 2.8k LOC) and `internal/store/postgres` (about 1.2k LOC) hold the most intricate logic: leases, replay, circuits, recovery, migrations. About 7.5k lines of PostgreSQL tests exist (`tests/postgres`, `internal/coordination/postgres/*_test.go`, `internal/store/postgres/*_test.go`), but they run only on a developer machine. A regression in the production profile can merge with green CI. Release notes cite manual validation, which does not protect day-to-day merges. CI also runs no `staticcheck`/`golangci-lint`, no `govulncheck`, and not the project's own `make semgrep`.

**Fix plan**

- [ ] Add a `postgres` job with `services: postgres:16` running `make test-postgres` (with `-race`). Add a second job with PgBouncer in transaction mode running `make test-postgres-pooler`. Make both required.
- [ ] Add `govulncheck ./...` and `staticcheck ./...` (or `golangci-lint` with a small, agreed set of linters).
- [ ] Run `make semgrep-templates` in CI, since the template rules already exist.
- [ ] Add the F2 contention benchmark as a scheduled (nightly) job with recorded results, not a merge gate.

**Acceptance criteria.** A deliberately broken PostgreSQL admission query fails a required CI check.

## Findings: P2

### F6. Least-pressure routing herds bursts onto one backend

**Locations.** [`routing/router.go#L94-L123`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/routing/router.go#L94-L123); candidates built at [`gateway/forward.go#L221-L231`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward.go#L221-L231); EWMA at [`monitor/worker.go#L193-L194`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/monitor/worker.go#L193-L194); in-flight counted per replica at [`monitor/manager.go#L374`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/monitor/manager.go#L374); defaults [`config.go#L143-L166`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/config/config.go#L143-L166).

**Problem.**

- Pressure comes from metrics scraped every 1 s and smoothed with a 4 s EWMA. Between scrapes it is constant.
- The router picks the minimum pressure. It uses the live signal, the gateway's own in-flight count, only to break ties within ε = 0.02.
- In a burst, every request until the next scrape goes to the same backend.
- With several replicas each one herds independently, because in-flight counts are per replica.
- Session affinity reduces the effect only for requests that carry a session ID.

**Fix plan**

- [ ] Add live load to the score, for example `pressure + w × gatewayInflight / runningSoft`, or apply in-flight increments to the backend's pressure until the next scrape.
- [ ] Alternatively, use power-of-two-choices among eligible backends weighted by pressure.
- [ ] Benchmark: 4 fake backends, a burst of 200 requests within 100 ms; report the maximum per-backend share.

**Compatibility.** Process-local.

### F7. Forced `include_usage` changes the client-visible stream

**Locations.** [`gateway/service.go#L502-L528`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/service.go#L502-L528); bytes are copied through unchanged at [`proxy/proxy.go#L224-L239`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/proxy/proxy.go#L224-L239).

**Problem.** To meter tokens, streaming Chat Completions and Completions requests are rewritten with `stream_options.include_usage = true`, even when the client explicitly sent `false`. vLLM then emits an extra final chunk with `"choices": []` and a `usage` object, and the gateway forwards it. Official OpenAI SDKs handle this. Hand-written clients and some framework versions index `choices[0]` on every chunk and fail on the last one. The behavior appears only in internal design notes, not in the README or the operations guide.

**Fix plan**

- [ ] When the client did not request usage, strip the usage-only event from the downstream stream (the SSE parser already frames events), or
- [ ] at minimum document it in the README Client API section and in `operations.md`.

**Compatibility.** Process-local. Stripping changes client-visible bytes, so add a test that client-requested usage is preserved.

### F8. The registry publication lock couples admission latency to PostgreSQL and to key-usage bookkeeping

**Locations.** [`forward_admission.go#L276-L298`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward_admission.go#L276-L298) (admission runs inside `WithSnapshot`); [`registry/registry.go#L51-L72`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/registry/registry.go#L51-L72), [`#L147-L193`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/registry/registry.go#L147-L193); [`cmd/gateway/application.go#L483-L494`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L483-L494); [`internal/apikey/usage.go`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/apikey/usage.go).

**Problem.** `WithSnapshot` takes `publication.RLock()` and runs `s.admission.Acquire`, a full PostgreSQL transaction (F2), while holding it. Every publication takes the write lock:

- `Reload`, `MarkKeyRevoked` and `MarkBackendDeleted`;
- also `MarkKeyUsed`, which the usage recorder calls after persisting `last_used_at`, about once per minute per active key.

Go's `RWMutex` blocks new readers while a writer waits. Each key-usage touch therefore waits for the slowest admission in flight and, meanwhile, blocks all new admissions. With 60 active keys this happens about once per second; each stall lasts as long as the slowest PostgreSQL admission, up to 500 ms. Linearizing admission against *policy* publication is a deliberate safety property. `last_used_at` is not policy.

**Fix plan**

- [ ] Keep key usage outside the policy snapshot: a separate `sync.Map` or atomic map of `keyID → lastUsedAt`, merged only for Admin views.
- [ ] Consider an optimistic scheme instead of holding the read lock across I/O: record the snapshot revision, run `Acquire` (which already checks the database revision), and re-check after. The database is already the source of truth for revision staleness.

**Compatibility.** Process-local.

### F9. Repeated JSON work on the request path

**Locations.** Up to 4 decode/encode passes on the request body: [`service.go#L462-L500`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/service.go#L462-L500) (`rewritePayload`, `replaceModel`), [`#L502-L528`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/service.go#L502-L528) (`forceStreamingUsage`), and [`admission/request_size.go#L47-L79`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/admission/request_size.go#L47-L79) when size admission is on. Per SSE event: [`proxy/usage.go#L208-L245`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/proxy/usage.go#L208-L245).

**Problem.**

- With a 16 MiB body limit, long-context requests are unmarshalled into `map[string]json.RawMessage` and re-marshalled several times. Every pass allocates roughly the body size.
- All of this happens **before** admission, so shed requests pay it too (compare F2).
- On the response side, every SSE event is decoded into `map[string]any` to look for `usage`. At high token rates this is the dominant per-token CPU cost of the gateway.

**Fix plan**

- [ ] Parse the request body once into `map[string]json.RawMessage`. Apply all rewrites (priority removal, model replacement, stream options) and marshal once.
- [ ] Pre-filter SSE events with `bytes.Contains(event, []byte("\"usage\""))` (and `response.completed` for Responses) before decoding.
- [ ] Add a benchmark (`go test -bench`) for a 1 MiB chat body and a 2,000-event stream.

### F10. Request-size admission rejects requests with fields outside a fixed allow-list

**Locations.** [`admission/request_size.go#L40-L79`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/admission/request_size.go#L40-L79), [`#L207-L209`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/admission/request_size.go#L207-L209); returned as 400 by [`gateway/forward.go#L164-L171`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward.go#L164-L171).

**Problem.** When a pool enables request-size admission, any top-level field not in the per-endpoint allow-list returns 400 `request_size_unsupported`. The `utf8_bytes` fallback does not apply to this check. Missing fields include ones that common agents and SDKs send:

- `parallel_tool_calls` and `reasoning_effort` (Chat Completions);
- `previous_response_id`, `parallel_tool_calls` and `include` (Responses);
- vLLM guided-decoding and structured-output fields, `prompt_logprobs`, `best_of`, `truncate_prompt_tokens`, `cache_salt`.

Failing closed when an unknown field *might* change the prompt is defensible. But operators cannot extend the list, and `operations.md` does not document the list.

**Fix plan**

- [ ] Document the allow-list and the 400 behavior in `operations.md#request-size-admission`.
- [ ] Add a per-pool (or per-estimation-profile) extension list, and/or a mode that admits unknown fields with the fallback overhead.
- [ ] Add the common SDK fields above that do not affect prompt rendering.

**Compatibility.** If the list becomes part of pool policy stored in the database, follow the schema rules in [AGENTS.md](../AGENTS.md). A process-local configuration variable avoids that.

### F11. Residual stale-reconcile race in PostgreSQL mode (2026-09-05 #2)

**Locations.** Watcher path [`cmd/gateway/application.go#L151-L167`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L151-L167) vs Admin path [`httpapi/admin.go#L473-L501`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/admin.go#L473-L501); [`monitor/manager.go#L80-L140`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/monitor/manager.go#L80-L140).

**Problem.** Admin publication is serialized by `publishMu`; the PostgreSQL `WatchConfig` reload is not.

1. The watcher evaluates `backends(registryValue.Snapshot())` at revision R1.
2. `Manager.Reconcile` performs a PostgreSQL round trip (`CircuitCoordinator.Reconcile`).
3. Meanwhile an Admin publication applies R2.
4. The watcher then applies its R1 backend list.

Runtime workers revert to R1 until the next poll, at most `ConfigPollInterval` plus jitter (≤6 s by default). The watcher polls continuously, so the problem self-heals, but a newly added backend can be unmonitored and unroutable for that window.

**Fix plan**

- [ ] Route both paths through one publisher (shared mutex), or pass the snapshot revision into `Reconcile` and ignore stale ones.

### F12. `LISTEN` connections use the migration (schema-owner) role

**Locations.** [`store/postgres/watch.go#L78`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/store/postgres/watch.go#L78); guidance in [`postgresql-production.md#L19-L22`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/docs/postgresql-production.md?plain=1#L19-L22) and [`#L60`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/docs/postgresql-production.md?plain=1#L60).

**Problem.** The configuration and circuit watchers open long-lived connections with `LLMGW_DATABASE_MIGRATION_URL`. In the documented setup this is `llmgw_migrator`, the role with schema ownership and DDL privileges. The production guide says the runtime identity holds `LISTEN` permissions. The reason is understandable: `LISTEN` needs a direct, session-mode connection, and the runtime URL may go through a transaction-mode pooler. The effect is still two persistent owner-privileged sessions per replica.

**Fix plan**

- [ ] Add `LLMGW_DATABASE_LISTEN_URL` (direct endpoint, runtime role), defaulting to the migration URL only when unset, and warn at startup when the fallback is used.

### F13. Analytics stores raw per-request rows for 90 days and aggregates on read

**Locations.** [`store/migrations/003_usage_analytics.sql`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/store/migrations/003_usage_analytics.sql); retention default [`config.go#L173`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/config/config.go#L173); unmerged branch `codex/postgresql-analytics-rollups` (8 commits, last on 2026-12-11).

**Problem.** At 20 req/s a 90-day window holds about 155 million rows. Dashboards aggregate them on read, sharing the analytics pool with writes (F1). The rollup branch addresses PostgreSQL only, and SQLite (the default profile) has no equivalent. That branch adds a PostgreSQL migration, which [AGENTS.md](../AGENTS.md) says must not land until the "newer migration blocks older binaries" boundary is resolved and tested.

**Fix plan**

- [ ] Resolve the migration boundary first. Options: run migrations as an explicit, separate step instead of on every start; or let older binaries tolerate a newer, additive schema version.
- [ ] Merge rollups; add an equivalent (or a much shorter default retention) for SQLite.
- [ ] Document expected storage per million requests and the retention recommendation.

## Findings: P3

### F14. Admin and metrics share the public listener; the CSRF cookie is never `Secure`

**Locations.** [`application.go#L326-L373`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L326-L373); [`httpapi/admin_auth.go#L18-L23`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/admin_auth.go#L19-L24), [`#L74-L77`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/admin_auth.go#L74-L77).

**Problem.** `/admin`, `/admin/api` and `/metrics` (which carries client, model and backend names) are served on the same address as `/v1`. [deployment.md](deployment.md) correctly requires the reverse proxy to restrict them, so safety depends on proxy configuration. Basic auth has no attempt limiting. `AdminSecurityConfig.SecureCookie` exists but is never set by the application, so the `llmgw_csrf` cookie lacks `Secure` even behind TLS.

**Fix plan**

- [ ] Optional `LLMGW_ADMIN_LISTEN_ADDRESS` serving `/admin*` and `/metrics`; when set, return 404 for them on the public listener.
- [ ] `LLMGW_ADMIN_SECURE_COOKIE` (default true when an admin listener or a TLS-terminating proxy is declared).
- [ ] Simple per-IP failure throttling on Basic auth.

### F15. Fixed `Retry-After` synchronizes retries

**Locations.** [`config.go#L165`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/config/config.go#L165); [`httpapi/errors.go#L22-L32`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/httpapi/errors.go#L22-L32).

**Problem.** Every overload rejection carries `Retry-After: 2`. OpenAI SDKs honor short `Retry-After` values and retry automatically, so shed batch workers return in synchronized waves every 2 s. That feeds F2.

**Fix plan**

- [ ] Add jitter (for example 2–5 s), and scale with pool state (longer in `saturated`/`emergency`) and with the client's class (longer for Background).

### F16. Usage capture silently stops for large SSE events and compressed bodies

**Locations.** [`proxy/usage.go#L14-L17`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/proxy/usage.go#L14-L17), [`#L186-L206`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/proxy/usage.go#L186-L206); [`proxy/headers.go#L21-L30`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/proxy/headers.go#L21-L30).

**Problem.**

- An SSE event larger than 64 KiB disables inspection for the rest of the response. This is possible with large `logprobs` or tool-call payloads.
- The client's `Accept-Encoding` is forwarded upstream, and Go does not decompress responses it did not request compression for. If a proxy in front of vLLM compresses responses, usage parsing fails.
- In both cases usage is lost, so soft TPM is not debited, analytics have gaps, and the only signal is `llmgw_usage_parse_failures_total`.

**Fix plan**

- [ ] Strip `Accept-Encoding` upstream (or request identity encoding).
- [ ] Keep scanning past oversized events instead of disabling inspection; only the oversized event is skipped.

### F17. Releases are checksummed but not signed or attested

**Location.** [`.github/workflows/release.yml`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/.github/workflows/release.yml).

**Fix plan**

- [ ] `actions/attest-build-provenance` for archives and the GHCR image; keyless `cosign sign` for the image; an SBOM (`syft`) attached to the release. Document verification next to the existing checksum instructions.

### F18. Repository hygiene

- Local untracked artifacts (`.playwright-mcp/`, `output/`, a Markdown copy of the technical specification, two Russian research notes) are not covered by `.gitignore`. Commit the research notes that are meant to be kept; ignore the rest.
- [AGENTS.md](../AGENTS.md) starts with instructions for a specific external tool (`codebase-memory-mcp`) that contributors may not have. Keep the project policy (coordination compatibility) and move tool-specific guidance to local configuration.
- `docs/superpowers/` holds 26 internal agent plan and specification files in the public tree. Consider moving them to a `docs/internal/` or `design/` directory with an index, or archiving superseded ones.
- Many merged local and remote `codex/*` branches; prune them after merge.

## Code health and engineering practice

### Strengths

- **Test discipline.** 728 test functions; about 1.7 lines of test per line of production code; the race detector in CI; integration tests with a fake vLLM; opt-in real-GPU e2e; browser tests for the Admin UI. JavaScript unit tests (19) pass.
- **Careful lifecycle code.** Panic-safe releases of leases, backend permits and reservations (`forwardLifecycle.rollbackOnPanic`, `forwardAttempt`). Exactly-once completion via `sync.Once`. A streaming abort propagates as `ErrAbortHandler`.
- **Correct HTTP proxy hygiene.** Hop-by-hop and `Connection`-listed headers removed in both directions; redirects not followed; `Authorization` replaced per backend.
- **Security basics done right.** Keys stored as HMAC-SHA256 with a server secret and compared in constant time, plaintext shown once. Constant-time Basic auth. Double-submit CSRF with `SameSite=Strict`. Strict CSP, `X-Frame-Options`, no-store. No `template.HTML` or `innerHTML` in the Admin UI.
- **Strict configuration validation** at startup: threshold ordering, KV limits, lease-interval ratios, mutually exclusive SQLite/PostgreSQL settings.
- **Documentation culture.** Design specs, plans, release notes, an explicit compatibility policy, and evidence logs.

### Weaknesses

- **Very large functions.** `newGatewayApplication` is 334 lines ([`application.go#L61-L395`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L61-L395)). Other examples: `TokenizationCoordinator.acquireTokenization` (190), `CircuitCoordinator.complete` (175), `AdmissionCoordinator.acquire` (166), `Service.acquireForwardAdmission` (125). The admission function mixes estimation, emergency fallback, stale-configuration retry and lease tracking in one loop.
- **Long lines.** 275 non-test lines exceed 160 characters; 76 exceed 250 (for example the composite condition at [`forward_admission.go#L280-L284`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/internal/gateway/forward_admission.go#L280-L284)). They hurt review and diffs.
- **Wiring through type assertions.** `admissionCoordinator.(coordination.AdmissionRuntime)`, `.(coordination.CleanupBatcher)`, `.(*coordpostgres.AdmissionCoordinator)` are applied to the observer-wrapped coordinator ([`application.go#L180`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L180), [`#L238`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L238), [`#L388`](https://github.com/rislanov/vllm-priority-gateway/blob/7de3bbf7c794dcf2475f2146a75f19415a2b529c/cmd/gateway/application.go#L388)). A new wrapper that misses a method panics at startup. Prefer explicit interfaces in the constructor signatures.
- **A 28-field `gateway.Dependencies`** with several optional function hooks. Grouping (tokenization, coordination, routing) would make construction and tests clearer.
- **Time in tests.** 50 `time.Sleep` calls and no `testing/synctest`. The EWMA, hysteresis, circuit-window and lease-renewal logic is a natural fit for synctest bubbles (stable since Go 1.25), which removes flakiness and wall-clock cost.
- **A single global mutex in `monitor.Manager`** guards workers, pool runtime, in-flight counts and probes. Every request takes it several times (`PoolSnapshot` iterates all workers under it). This is fine at current scale; note it for larger fleets.

## Recommended plan

### Phase 1 — protect the promise (1–2 weeks)

1. F1: non-blocking, measured analytics; separate writer connection; deadlines on Admin analytics.
2. F4: split stream/non-stream header timeouts; no non-stream retry by default.
3. F2 (part): local short-circuit for `EffectiveLimit == 0` (no database, no tokenizer); move `RefreshInflight` off the hot path.
4. F3 (part): hysteresis before degrading; `lock_timeout` below the coordination timeout.
5. F5: PostgreSQL and pooler jobs in CI as required checks; `govulncheck`, `staticcheck`.

All Phase 1 items are process-local and leave the coordination contract, the policy fingerprint and the schema unchanged.

### Phase 2 — measure and harden (2–4 weeks)

1. The F2 contention benchmark (replicas × parallelism × rejection mix, cross-host database); decide from data whether the per-pool row lock design needs to change (sharded counters, advisory locks, or per-replica quotas with periodic rebalancing).
2. F3 remaining: emergency caps derived from policy; faster partial recovery.
3. F6 routing with live load; F7 usage-chunk stripping; F8 key usage outside the publication lock; F9 single-pass JSON and SSE pre-filter; F10 allow-list documentation and extension; F11 single publisher; F12 listen URL.
4. Resolve the migration-on-start boundary, then F13 (rollups for both stores).

### Phase 3 — product (next quarter)

1. Positioning: SQLite single-replica as the lightweight primary path; PostgreSQL as an advanced profile with its own SLOs.
2. Class-level shares per pool and a configurable fraction matrix.
3. Optional short priority queue for High/Critical.
4. Kubernetes stance: discovery, or explicit interoperability with llm-d/GIE.
5. Updated competitive comparison; batch-client recipe; F14–F18.

## Method and limitations

- **Sources read in full:** `cmd/gateway/application.go`, `cmd/gateway/server.go`, `internal/httpapi/public.go`, `internal/httpapi/admin_auth.go`, the publication part of `internal/httpapi/admin.go`, `internal/gateway/{service,forward,forward_admission}.go`, `internal/proxy/{proxy,usage,headers}.go`, `internal/registry/registry.go`, `internal/routing/router.go`, `internal/pressure/pressure.go`, `internal/admission/policy.go`, `internal/analytics/recorder.go`, `internal/config/config.go`, `internal/store/postgres/watch.go`, `internal/apikey/*.go`, CI workflows, Dockerfile, Makefile. Targeted reading of `internal/coordination/postgres/{admission,circuit,failure_observer}.go`, `internal/coordination/{recovery,emergency,errors}.go`, `internal/monitor/manager.go`, `internal/store/{sqlite,clients}.go`, `internal/admission/request_size.go`, `internal/gateway/token_estimator.go`, and the documentation.
- **Not reviewed in depth:** tokenization coordination internals, circuit replay and cleanup, lease renewal batching, the Admin HTML handlers beyond CSRF and escaping, the loadgen and fake-vLLM tools, and most tests (used for intent and for coverage gaps only).
- **Executed:** `node --test tests/browser/*.unit.test.mjs` (19/19 pass), `gofmt -l` (clean), line-length and function-length statistics.
- **Not executed locally:** the Go test suite, `go vet` and the race detector; the review environment could not download the Go 1.27.3 toolchain or modules. No GPU, PostgreSQL or Docker runs were performed.
- **CI:** the pull request that added this document (application code identical to `7de3bbf`) passed all required checks: unit tests, race detector, `go vet`, binary build, Docker image build and Admin UI browser tests. CI does not include PostgreSQL (F5). The `codebase-memory-mcp` graph tools named in [AGENTS.md](../AGENTS.md) were not available; direct source reading and grep were used instead, so no index-coverage claim is made.
- **Consequently**, timing-dependent statements (F1 drain rate, F2 lock-hold estimates, F3 window length, F6 herding) are derived from the code and defaults and must be confirmed by the measurements listed in each finding's acceptance criteria.
- The competitive section reflects public documentation found on 2026-12-12; it is not a benchmark.
