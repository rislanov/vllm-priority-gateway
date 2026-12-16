# PostgreSQL analytics rollups

**Plan a maintenance window for migration 000008.** Stop every gateway
using schema 7 before starting the first upgraded replica. A rolling
upgrade across this boundary can silently omit requests from daily totals.
After migration, v0.7.0 cannot start on the upgraded database. Returning
to that version requires a pre-upgrade backup.

## What changes

PostgreSQL keeps daily UTC totals and the latest client and model names
indefinitely. **The default retention for individual requests drops from
90 to 30 days on both new and existing PostgreSQL installations.** Request
lists, the details API and CSV follow this window. Existing explicit
`LLMGW_ANALYTICS_RETENTION` values still apply. SQLite retains its 90-day
default.

Analytics is best effort. A database failure can leave gaps in request
history and totals even when inference succeeds. Failed batches are logged
and counted in `llmgw_usage_persistence_failures_total` without automatic
retry. Monitor this counter and `components.analytics` in `/readyz`.

## Inference header waits

Streaming keeps 30s and one header retry. Batch now defaults to 5m and no
header retries. Explicit globals still apply independently. Remove old
`LLMGW_RESPONSE_HEADER_TIMEOUT=30s` and `LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES=1`
pins, check mode overrides, recreate containers and verify startup logs to
adopt the new defaults. Keep both pins for the old policy during rollout.
An omitted `stream`, `false` and `null` select non-streaming mode. The gateway
forwards explicit `null` as `false`, including OpenAI Python SDK requests with
`stream=None`. Only `true` enables streaming. Other values return HTTP 400. Check [timeouts and drain budgets](../operations.md#inference-header-timeouts).

## Upgrading from schema 7

1. Record the current image and settings. Keep coordination settings unchanged
   and `LLMGW_COORDINATION_RESET_ON_START=false`. Choose the final retention
   for all replicas (unset for 30 days, `2160h` for 90 days or `0` to disable
   cleanup). Keep cleanup disabled until reconciliation finishes.
   Increasing the window later cannot recover deleted details.
2. Suspend automatic restarts, stop incoming traffic, drain requests and SSE
   streams, then shut down all old replicas gracefully.
3. Take and verify a restorable backup. With writers stopped, record the
   result of the following query.

   ```sql
   SELECT count(*) AS requests, coalesce(sum(input_tokens), 0) AS input_tokens,
          coalesce(sum(output_tokens), 0) AS output_tokens
   FROM usage_requests;
   ```

4. Start one upgraded gateway with `LLMGW_ANALYTICS_RETENTION=0`. It migrates the database and
   builds totals from all remaining history, including requests older than
   the new retention window. Allow time for a full scan. No separate import
   or manual SQL migration is required.
5. Before restoring traffic, check that the first query below returns version
   8 with `dirty=false`. Compare the second result with the **pre-upgrade**
   snapshot. Run the [full reconciliation check](../postgresql-production.md#analytics-schema-8-upgrade)
   before restarting with the intended retention or admitting traffic.

   ```sql
   SELECT version, dirty FROM schema_migrations;

   SELECT coalesce(sum(request_count), 0) AS requests,
          coalesce(sum(input_tokens), 0) AS input_tokens,
          coalesce(sum(output_tokens), 0) AS output_tokens
   FROM usage_daily;
   ```

6. Verify runtime permissions on the new tables, open the authenticated
   Analytics page and check a known range. Restart the first gateway with
   the intended retention, then start the remaining upgraded replicas.
   Confirm `/coordination-readyz`, `/inference-readyz` and the
   analytics component in `/readyz` on each replica before reopening traffic.

## Rollback

If validation fails, keep traffic stopped. To return to v0.7.0, stop all
upgraded gateways, restore the pre-upgrade backup to an isolated database
and verify clean schema 7. Start the previous image against that restored
database, check readiness and keep the upgraded database fenced from writes.

If traffic has already resumed, drain it first and preserve the current
database. Restoring the snapshot discards subsequent changes, including
key revocations. Reconcile those changes before reopening traffic. Do not
edit migration metadata or run a destructive down migration. Dropping the
rollups cannot recover deleted request details.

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

## Usage through gzip preferences and large SSE events

Inference now requests identity encoding. Allow identity or remove explicit
exclusions to avoid HTTP 406. Unexpected encoded upstream responses pass
through with unknown usage and increment `llmgw_usage_unsupported_encoding_total`.
The JSON depth limit is 256. The 64 KiB capture limit applies to each usage
object, so large final Responses events can supply actual counts. A valid
later event can restore usage after a parsing warning. Check
`usageDiagnostic` and `usageAvailable` together and compare TPM by replica
version during rollout. See [operator guidance](../operations.md#inference-compression-and-token-accounting).

## Inference readiness

On startup and recovery, `/inference-readyz` now waits for at least one
enabled pool to become available for admission with an eligible backend.
This closes a window where the probe could return 200 while the first
request still received 503. During backend replacement, an old worker
with the same ID no longer counts toward readiness or the available
backend count in `/v1/load`. Transient congestion does not fail the probe.
