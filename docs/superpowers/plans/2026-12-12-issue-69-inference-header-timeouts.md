# Separate inference header timeouts and retry budgets

[Issue #69](https://github.com/rislanov/vllm-priority-gateway/issues/69) · Base `4b1024980eba09360858997cde8a218e3dbf263c` · Branch `codex/issue-69-inference-header-timeouts`

Long batch generations can spend more than 30 seconds computing before the first response header. A retry can duplicate GPU work. Give these requests more time while keeping fast failover for streaming clients. This plan extends the existing retry loop from #58.

## Proposed configuration

| Request mode | Header wait per attempt | Additional attempts after a header timeout |
|---|---|---|
| Streaming | `LLMGW_STREAMING_RESPONSE_HEADER_TIMEOUT` = `30s` | `LLMGW_STREAMING_RESPONSE_HEADER_TIMEOUT_RETRIES` = `1` |
| Non-streaming | `LLMGW_NON_STREAMING_RESPONSE_HEADER_TIMEOUT` = `5m` | `LLMGW_NON_STREAMING_RESPONSE_HEADER_TIMEOUT_RETRIES` = `0` |

These names are proposed. Resolve each cell independently. Use the mode-specific value when set, then the corresponding explicit global value (`LLMGW_RESPONSE_HEADER_TIMEOUT` or `LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES`), then the table default. For example, setting only global retries to 0 and streaming retries to 2 yields 30s/2 and 5m/0.

Both global keys remain supported. Develop alongside #68A. Rebase and merge the two PRs separately, then base #71 on both merged changes. Leave analytics queue handling and SSE decoding to their respective plans.

## Implementation sequence

### 1. Preserve explicit configuration and Compose parity

- [ ] In `internal/config/config_test.go`, add table-driven tests for a fresh install, each legacy key alone, both globals, partial overrides, explicit zero, bounds 0 and 8, invalid retries, malformed and nonpositive durations, and empty values. Reject invalid explicit settings even when overridden. A present empty string is invalid. Only an absent key falls through.
- [ ] In `internal/config/config.go`, resolve two typed inference policies at startup. Preserve the presence bit from `LookupFunc` for each legacy key. The populated defaults in `defaultConfig` cannot identify explicit values. Keep the existing global timeout behavior for other users of the shared HTTP client.
- [ ] In `compose.yaml`, use a bare mapping entry for each of the six keys (for example, `LLMGW_RESPONSE_HEADER_TIMEOUT:`). Avoid interpolation that substitutes a default or an empty string. Comment out assignments in `.env.example`. In `tests/compose/compose_test.go`, render development and release configurations with a clean environment, a copied example, a legacy override and a partial mode override. Distinguish unresolved keys from empty strings in the JSON fixture. Verify omitted keys stay unset in the container and compare effective settings with direct `config.Load` results.
- [ ] Log the resolved timeout and retry count for each mode once at startup. Warn once if a global setting supplies any effective value. Identify the affected settings and modes, and avoid warning about fully overridden keys. Test the logs with absent, partial, zero and fully overridden settings. Never log the environment.
- [ ] Add this upgrade note for installations that copied the old example. Remove both `LLMGW_RESPONSE_HEADER_TIMEOUT=30s` and `LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES=1` from the deployment environment to opt into the new defaults. Check for mode overrides, recreate the containers and verify the startup log. Retaining those globals explicitly keeps the old policy when no mode override is present.

### 2. Validate and carry the request mode through the gateway

- [ ] Extend `internal/gateway/usage_test.go` and `internal/httpapi/public_test.go` for `/v1/chat/completions`, `/v1/completions` and `/v1/responses`. Use this contract on all three endpoints after existing authentication and model access checks.

| Top-level `stream` | Expected behavior |
|---|---|
| Absent or JSON `false` | Non-streaming |
| JSON `true` | Streaming |
| Strings (including `"true"`), numbers, arrays or objects | HTTP 400 with a field-specific error |
| Explicit `null` | HTTP 400 under the strict boolean rule, subject to the compatibility check below |

- [ ] Test explicit `null` separately from omission with supported SDKs and the deployed vLLM version. Record actual serialized requests and backend behavior, including string coercion, without sensitive data. If clients depend on null, flag that compatibility decision before merge. Go unmarshalling null into a bool can succeed silently. Check the JSON type explicitly. Ignore nested `stream` keys. Verify invalid values cause zero upstream calls, retries or token reservations and preserve existing error precedence.
- [ ] In `internal/gateway/service.go`, have the existing `forceStreamingUsage` helper return the mode alongside the payload. Inspect the exact `stream` key before the endpoint-specific rewrite. Keep `include_usage` injection confined to the two Completions endpoints. Responses should pass through unchanged. Keep the shared `rewritePayload` contract used by tokenization.
- [ ] Store the flag on `resolvedForwardRequest` during `prepareForwardPayload` in `internal/gateway/forward.go`. Propagate it to a new `proxy.Request.Streaming` field on the final admitted request. Test the stale-configuration rebuild and alternate selection. Never infer the mode from response headers or reparse the body during retries.

### 3. Select a fixed transport and budget once per request

- [ ] Add a small mode dispatcher satisfying `gateway.Forwarder`. At entry select one of two existing `*proxy.Proxy` instances by `request.Streaming` and delegate the complete `Forward` call. Use `NewWithResponseHeaderTimeoutRetries` for each instance. Keep the current constructors and redirect handling intact.
- [ ] In `cmd/gateway/application.go`, build the clients **before** starting monitor workers. Clone the base `http.Transport` once per distinct additional timeout, preserve HTTP/2, proxy, dial, TLS and pooling options, and set `ResponseHeaderTimeout` before use. Equal timeouts can share a transport even when retry budgets differ. Keep the original client for health, metrics and tokenization. Track and close all owned idle pools on shutdown and failed initialization. Document the additional idle connection budget. Avoid shared mutation, per-attempt transport allocation and whole-body deadlines.
- [ ] Preserve `internal/proxy/proxy.go` semantics. Only `isResponseHeaderTimeout` selects the mode budget. Keep a single retry counter across mixed failures, the existing limit of one for other transport and eligible pre-commit read failures, and exclusion of all prior targets. Honor cancellation before selection and after acquiring an alternate. Complete each target exactly once, retain neutral cancellation and circuit failure classification, and never retry HTTP error responses or a committed response.

- [ ] In `internal/observability/metrics.go`, add counters for response header timeouts and actual retries following them, labelled only by `mode` (`streaming` or `non_streaming`). Preserve the existing `llmgw_retries_total{model,backend}` series. Count each timed-out attempt once, and count a retry only when the next attempt actually starts. Verify cancellation and no-alternate cases, including mixed failures and zero retries.

### 4. Prove behavior and document the upgrade

- [ ] Extend `internal/proxy/proxy_test.go` and `cmd/gateway/main_test.go` with short timers and local TLS servers. Assert the negotiated protocol separately for HTTP/1.1 and HTTP/2. Interleave both modes on the same gateway under the race detector. Use barriers to delay headers and flush headers before a body or SSE pause longer than the timer. Assert byte integrity, no alternate for a non-streaming header timeout, and one distinct eligible streaming alternate. Cover cancellation, no alternate, mixed failures, status errors, and invalid retry targets.
- [ ] In `internal/gateway/service_retry_test.go` and `tests/integration/streaming_retry_test.go`, assert backend completion order, circuit outcomes, released leases, final usage and one request-level retry count. Preserve key revalidation. Combine with #68 and #71 tests when available. Keep this change independent of recording and usage inspection.
- [ ] Add an opt-in 45-second acceptance case `TestNonStreamingDefaultDelayedHeaders` in `cmd/gateway/main_test.go`, gated by `LLMGW_TEST_LONG_HEADERS=1`. Start the actual gateway with all six keys absent. Have a fake upstream delay headers for 45 seconds and return a valid completion. Assert success, one upstream execution and zero retries. Keep default-value assertions and the accelerated protocol tests in ordinary CI.
- [ ] Update `README.md`, `docs/operations.md` (replace the blanket single-retry claim) and `docs/releases/unreleased.md`. Explain the new implicit defaults, legacy precedence, explicit zeros and the cost of repeat execution. Include a batch example with a finite client deadline and reverse-proxy timeouts covering admission, header waits across attempts and body time. Estimate the wait for non-streaming headers from queue delay, prompt processing, expected output tokens divided by measured tokens per second, and a margin. Validate against observed tail latency under load. Five minutes is a starting point. Treat `/v1/load` as advisory. Bound client retries with jitter and honor `Retry-After`. Warn that a timeout can leave the original generation running.
- [ ] For upgrades needing the old behavior, pin both globals to `30s` and `1` on every replica before rollout. Remove the pins deliberately after rollout. Check long-request drain budgets. Keep the coordination fingerprint, schema, leases and token policy unchanged. Follow the separate schema 8 stop/start procedure if crossing that boundary.

## Verification commands for implementation

```sh
go test -count=1 ./internal/config ./internal/gateway ./internal/httpapi ./internal/proxy ./cmd/gateway
go test -count=1 -race ./internal/proxy ./internal/gateway ./cmd/gateway ./tests/integration
go test -count=1 -v ./tests/compose
LLMGW_TEST_LONG_HEADERS=1 go test -count=1 -timeout 2m -run '^TestNonStreamingDefaultDelayedHeaders$' -v ./cmd/gateway
go test -count=1 ./...
```

Record which tests actually ran, including Compose availability and the opt-in 45-second case. Attach the resolved mode matrix and observed attempt counts to the implementation PR.
