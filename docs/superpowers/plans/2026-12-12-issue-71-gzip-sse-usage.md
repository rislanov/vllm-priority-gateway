# Preserve authoritative usage through compression negotiation and large SSE events

[Issue #71](https://github.com/rislanov/vllm-priority-gateway/issues/71) · Base `4b1024980eba09360858997cde8a218e3dbf263c` · Branch `codex/issue-71-gzip-sse-usage`

**Goal** — Recover actual input, output and optional cached token counts when a client advertises gzip or an intermediate SSE event exceeds 64 KiB. Preserve response content, time to first flush and cancellation. These steps describe proposed work.

## 1. Negotiate readable inference responses

- [ ] Add failing cases in `internal/proxy/headers_test.go` and `internal/proxy/proxy_test.go`. Use an HTTP upstream that actually compresses when offered gzip. Cross JSON and SSE with explicit gzip, explicit identity and omitted `Accept-Encoding`. Capture the upstream header and inspect the downstream wire bytes with automatic decompression disabled. For the reproduction fixture expect 12 input tokens, 2 output tokens and no parse failure.
- [ ] In `internal/proxy/headers.go`, set `Accept-Encoding: identity` on the cloned inference headers in `PrepareUpstreamHeaders` when identity is acceptable. This also prevents the transport from implicitly requesting gzip. Keep tokenization, request body encoding and the original client headers unchanged. The tradeoff is potentially higher bandwidth in exchange for bounded inspection without a decompression stage.
- [ ] Respect explicit exclusion of identity, including `identity;q=0` and wildcard exclusion without an identity exception. Test repeated headers and explicit overrides. In those exceptional cases preserve negotiation. In `internal/proxy/proxy.go`, guard inspector selection in `forwardOnce` using the actual response encoding. If encoded bytes still arrive, preserve the upstream representation and report usage as unknown with reason `unsupported_encoding`. Document this limitation for upstreams that ignore negotiation.
- [ ] Assert the downstream status, payload, content type, content encoding and length match the representation actually sent. Include a fixed-length JSON response and a streaming response without a declared length. Use the first-flush barrier in `TestForwardInspectsUsageWithoutChangingStreamingBehavior` to prove the first chunk reaches the client before the final chunk exists. Cancel at that barrier and verify upstream termination. Retain the existing retry and commitment rules from `responseCopier`.

## 2. Recover at the next complete SSE event

- [ ] Replace `TestUsageInspectorDisablesAfterOversizedSSEEvent` in `internal/proxy/usage_test.go` with a regression expecting 3 input and 2 output tokens from the later valid chunk, alongside an SSE inspection warning. Retain the separate oversized JSON usage test.
- [ ] In `internal/proxy/usage.go`, replace the stream-wide `disableInspection` call in `writeSSE` with an event discard state. Keep the existing 64 KiB event limit including framing. On the first byte over the limit, clear any earlier provisional usage and mark the overflow. Carry forward whether the current line already has content or consists only of a pending CR. Process the overflowing byte itself. It may finish the delimiter.
- [ ] While discarding, track line state in constant space. Consume through a blank line using LF or CRLF, including split CR/LF pairs. A nonempty line, comment or further `data:` field within the same event cannot restart parsing. Reset event and line state at the delimiter and process remaining bytes in the same read. Keep forwarding every byte to the client. Never decode a discarded suffix.
- [ ] In `Result`, treat a pending oversized or unterminated data event at EOF as incomplete. Do not parse a valid-looking prefix or retain an earlier count across a later unreadable candidate. Finalization must be idempotent. Preserve the copier’s existing rule that interrupted reads and failed downstream writes cannot finalize usage.
- [ ] Keep `findAuthoritativeSSEUsage` and `normalizeTokenUsage` as the authority for complete events. A later complete top-level usage object or nested `response.completed.response.usage` can restore counts after a skipped or malformed event. Preserve the existing invalid non-null usage rejection and optional cache validation rules. Ignore interim null usage, comments and `[DONE]`. Never add multiple cumulative candidates.

| Stream outcome | Final accounting | Diagnostic |
| --- | --- | --- |
| Oversized intermediate event followed by complete valid usage | Charge the recovered counts once | Record the skipped event once per response |
| Oversized or malformed final candidate, truncated event or no reliable candidate | Unknown, release the full reservation | Report overflow, malformed, incomplete or absent usage |
| Valid input/output and invalid cache detail | Charge input/output once, leave cache unknown | Preserve the validation warning |
| Valid explicit zero counts | Preserve the reported zero values | No missing-usage warning |

- [ ] Test limit minus one, exact limit and limit plus one, repeated overflows, an oversized event containing a misleading usage suffix, and a valid candidate followed by an oversized final event. Include multiline data, usage-only Chat/Completions chunks and Responses completion events. Test one-byte reads, targeted splits around overflow and every delimiter byte, random chunking and a single read containing multiple events. Feed a multi-megabyte event incrementally and assert the retained buffer stays bounded.

## 3. Verify end-to-end attribution and operator signals

- [ ] Extend `internal/gateway/usage_test.go` with a real proxy and the compression-capable fixture. Exercise Chat Completions, Completions and Responses. Follow `result.Usage` to the deferred admission release in `internal/gateway/forward.go` and the final request event. Assert one completion, one soft-TPM debit of 14 for the 12+2 fixture, one token metric increment per direction and one matching analytics record when persistence succeeds. Include retry-before-commit and cancellation cases.
- [ ] Extend local and PostgreSQL completion tests in `internal/coordination/local/admission_test.go`, `tests/postgres/postgres_test.go` and `tests/postgres/token_reservation_http_test.go`. Verify replay cannot double debit, missing usage never debits estimated tokens, outstanding reservations return to baseline and missing fields remain nullable. Exercise a failed recorder write independently. Accounting must still complete even if [#68](https://github.com/rislanov/vllm-priority-gateway/issues/68) drops a record.
- [ ] Carry a bounded diagnostic reason from the proxy result through `internal/gateway/observer.go` and `forward.go` to structured completion logs in `internal/observability/log.go`. Distinguish recovered overflow from unavailable usage using the final usage presence. Preserve `llmgw_usage_parse_failures_total{format}` for parsing warnings, `llmgw_coordination_missing_usage_total` for unavailable accounting and `llmgw_usage_persistence_failures_total` for storage failures. Test deltas in `internal/observability/metrics_test.go`. Keep absent usage separate from a parse error. Never log response payloads.
- [ ] Update `docs/operations.md` and `docs/releases/unreleased.md` with supported encodings, JSON and SSE limits, recovery rules, diagnostic interpretation and expected increases in reported TPM where usage was previously missed. Preserve the database schema, coordination contract, policy fingerprint and replay semantics. For a staged rollout, compare usage coverage by replica version.

## Verification before merge

Run focused regression tests first, then the full suite. Use a disposable PostgreSQL database for the final command and check that the relevant cases actually ran. Record observed results and any skipped prerequisites in the PR.

```sh
go test -count=1 ./internal/proxy ./internal/gateway ./internal/observability ./internal/coordination/local
go test -count=1 ./...
go test -race -count=1 ./internal/proxy ./internal/gateway ./internal/analytics ./internal/observability
make test-postgres
```
