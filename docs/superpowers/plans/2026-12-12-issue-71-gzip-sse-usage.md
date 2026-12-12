# Preserve authoritative usage through compression negotiation and large SSE events

[Issue #71](https://github.com/rislanov/vllm-priority-gateway/issues/71) · Base `4b1024980eba09360858997cde8a218e3dbf263c` · Branch `codex/issue-71-gzip-sse-usage`

**Goal** — Recover actual input, output and optional cached token counts when a client advertises gzip or an SSE event exceeds 64 KiB, including the final Responses event. Preserve response content, time to first flush and cancellation. Implement after #69 and #68A have merged. Rebase first and reuse the mode validation and loss counters. Keep admission, retry and persistence behavior independent of parsing.

## 1. Negotiate readable inference responses

- [ ] Add failing cases in `internal/proxy/headers_test.go` and `internal/proxy/proxy_test.go`. Use an HTTP upstream that actually compresses when offered gzip. Cross JSON and SSE with explicit gzip, explicit identity and omitted `Accept-Encoding`. Capture the upstream header and inspect the downstream wire bytes with automatic decompression disabled. For the reproduction fixture expect 12 input tokens, 2 output tokens and no parse failure.
- [ ] In `internal/proxy/headers.go`, set `Accept-Encoding: identity` on every cloned inference request in `PrepareUpstreamHeaders`, including retries. Replace all incoming encoding preferences. This also prevents the transport from implicitly requesting gzip. Keep tokenization, request body encoding and the original client headers unchanged. The tradeoff is potentially higher bandwidth in exchange for bounded inspection without a decompression stage.
- [ ] For the three inference endpoints, reject clients that explicitly exclude identity with HTTP 406 Not Acceptable. Check after normal authentication and request validation but before admission, token estimation calls or model execution. Use the existing JSON error envelope. Assert zero upstream calls, no retries, no acquired leases and no circuit failures. Preserve non-inference routes.
- [ ] Parse all `Accept-Encoding` field lines and comma-separated entries case-insensitively. Test omitted, empty, `gzip`, positive identity weights, `identity;q=0`, `identity;q=0.000`, and `*;q=0` with and without a more specific positive identity entry. Reject explicit exclusion even if gzip is offered. Do not introduce downstream compression.
- [ ] In `internal/proxy/proxy.go`, guard inspector selection in `forwardOnce` using the actual response encoding. If an upstream still sends compressed bytes, pass the representation through unchanged, leave usage unknown, emit `unsupported_encoding` and increment a dedicated counter once per affected response. Never label metrics with arbitrary encoding strings.
- [ ] Assert the downstream status, payload, content type, content encoding and length match the representation actually sent. Include a fixed-length JSON response and a streaming response without a declared length. Use the first-flush barrier in `TestForwardInspectsUsageWithoutChangingStreamingBehavior` to prove the first chunk reaches the client before the final chunk exists. Cancel at that barrier and verify upstream termination. Retain the existing retry and commitment rules from `responseCopier`.

## 2. Stream JSON inside SSE events

The existing inspector buffers an entire SSE event. A final `response.completed` can contain the full generated output and the only authoritative usage. Apply the 64 KiB capture limit to the usage object alone. A valid large event with small usage must succeed without an overflow warning.

- [ ] Start with failing tests in `internal/proxy/usage_test.go`. Replace `TestUsageInspectorDisablesAfterOversizedSSEEvent` with a large intermediate payload followed by a valid 3-input, 2-output chunk. Add a final Responses event with a multi-megabyte `response.output`, a small `response.usage` and no later usage. Exercise both orders of `type` and `response`, and usage before and after output.
- [ ] In `internal/proxy/usage.go`, replace full-event buffering and `bytes.Join` with an incremental SSE field reader. Feed only `data:` values, removing at most one leading space and inserting a newline between values. Recognize comments, ignored fields, blank lines, LF, CRLF and split delimiters. Match `[DONE]` in bounded space. Retain neither complete lines nor generated text. Forward bytes promptly while inspection proceeds.
- [ ] Extract reusable streaming validation and capture logic from `writeJSON`. The current scanner only recognizes top-level usage. Extend it for exact paths `usage`, `response.usage` and the top-level `type` discriminator in SSE mode. Track bounded nesting, strings and escapes, including escaped keys. Skip irrelevant values incrementally. Keep ordinary JSON scoped to top-level usage. Compare the discriminator incrementally even when it follows the payload.
- [ ] Normalize a completed usage object, release the capture buffer for reuse and keep only compact candidates until the event boundary. Require valid JSON and complete SSE framing before accepting any candidate. Preserve `findAuthoritativeSSEUsage` precedence and `normalizeTokenUsage` validation. Only trust nested usage for `type == "response.completed"`. Ignore unrelated nested fields and interim top-level nulls. Test malformed envelopes, invalid non-null candidates, missing nested usage and invalid optional cache details.
- [ ] On malformed framing, excessive depth or an oversized usage object, discard the affected candidate. Keep scanning for the true blank-line boundary in bounded space, including remaining bytes in the same read. Never decode a suffix as a new event. Clear stale counts when a later potential authority is unreadable. A later complete authoritative event can restore usage after a damaged intermediate event. Explicitly update the old sticky-failure regression for invalid interim usage followed by a valid final event. Preserve a diagnostic for the earlier error.
- [ ] Make `Result` idempotent. Never infer a debit from an earlier provisional value, a lower bound or an estimate. Keep the existing handling of interrupted reads and failed downstream writes. Ensure the full token reservation is released even when usage is unknown.

| Stream outcome | Final accounting | Diagnostic |
| --- | --- | --- |
| Large valid event, including final Responses, with valid usage | Charge the reported counts once | No size warning |
| Damaged intermediate event followed by valid final usage | Charge the final counts once | Retain a recovery warning |
| Missing, oversized, malformed or truncated final authority, even after an earlier count | Unknown, no estimated debit | Record the appropriate failure or absence |
| Valid input/output and invalid cache detail | Charge input/output once, leave cache unknown | Preserve the validation warning |
| Valid explicit zero counts | Preserve the reported zero values | No missing-usage warning |

- [ ] Exercise usage sizes of 65,535, 65,536 and 65,537 bytes, arbitrarily long single lines, repeated malformed events, misleading usage strings, multiline data and multiple cumulative candidates. Use one-byte reads, random splits and targeted splits around delimiters, escapes and capture limits. Assert bounded buffer capacity and nesting as event size grows. Confirm the first chunk is delivered before the event finishes.

## 3. Verify end-to-end attribution and operator signals

- [ ] Extend `internal/gateway/usage_test.go` with a real proxy and the compression-capable fixture. Exercise Chat Completions, Completions and Responses. Follow `result.Usage` to the deferred admission release in `internal/gateway/forward.go` and the final request event. Assert one completion, one soft-TPM debit of 14 for the 12+2 fixture, one token metric increment per direction and one matching analytics record when persistence succeeds. Include retry-before-commit and cancellation cases.
- [ ] Extend local and PostgreSQL completion tests in `internal/coordination/local/admission_test.go`, `tests/postgres/postgres_test.go` and `tests/postgres/token_reservation_http_test.go`. Verify replay cannot double debit, missing usage never debits estimated tokens, outstanding reservations return to baseline and missing fields remain nullable. Exercise a failed recorder write independently. Accounting must still complete even if [#68](https://github.com/rislanov/vllm-priority-gateway/issues/68) drops a record.
- [ ] Carry a bounded diagnostic reason from the proxy result through `internal/gateway/observer.go` and `forward.go` to structured completion logs in `internal/observability/log.go`. Distinguish recovered overflow from unavailable usage using the final usage presence. Preserve `llmgw_usage_parse_failures_total{format}` for parsing warnings, `llmgw_coordination_missing_usage_total` for unavailable accounting and `llmgw_usage_persistence_failures_total` for storage failures. Test deltas in `internal/observability/metrics_test.go`. Keep absent usage separate from a parse error. Never log response payloads.
- [ ] Update `docs/operations.md` and `docs/releases/unreleased.md` with the new HTTP 406 behavior and client migration (allow identity), unexpected upstream encodings, JSON depth and usage capture limits, recovery rules, diagnostic interpretation and expected increases in reported TPM where usage was previously missed. Preserve the database schema, coordination contract, policy fingerprint and replay semantics. For a staged rollout, compare usage coverage by replica version.

## Verification before merge

Run focused regression tests first, then the full suite. Use a disposable PostgreSQL database for the final command and check that the relevant cases actually ran. Record observed results and any skipped prerequisites in the PR.

```sh
go test -count=1 ./internal/httpapi ./internal/proxy ./internal/gateway ./internal/observability ./internal/coordination/local
go test -count=1 ./...
go test -race -count=1 ./internal/proxy ./internal/gateway ./internal/analytics ./internal/observability
make test-postgres
```
