# PostgreSQL production profile

The gateway has two explicit, non-mixable deployment profiles.

| Profile | Persistence | Coordination | Supported replicas |
|---|---|---|---:|
| `sqlite` (default) | SQLite configuration and analytics | in-process admission and circuits | 1 |
| `postgres` | PostgreSQL 16+ configuration and analytics | PostgreSQL leases, RPM/soft-TPM buckets, circuit state and probe permits | 2+ |

Redis/Valkey is a possible future implementation of the backend-neutral coordination interfaces; it is not required or implemented in Production V1. There is no automatic SQLite/PostgreSQL data import or bidirectional synchronization.

## Configuration

For automatic migration at startup, select PostgreSQL explicitly and use a
TLS-protected runtime URL. For a [separate migration Job](#separate-migration-job-and-gateway-startup),
keep the migration secret out of the gateway Deployment.

```bash
LLMGW_DATABASE_DRIVER=postgres
LLMGW_DATABASE_URL='postgres://llmgw_runtime:...@db.internal/llmgw?sslmode=verify-full&default_query_exec_mode=exec'
LLMGW_DATABASE_MIGRATION_URL='postgres://llmgw_migrator:...@db-primary.internal/llmgw?sslmode=verify-full'
```

`LLMGW_DATABASE_MIGRATION_URL` must be a direct PostgreSQL connection when the runtime URL passes through a transaction-mode pooler. Runtime pgx pools force the simple extended-query `exec` mode and do not rely on session-prepared statements. Three independent pools isolate configuration (`LLMGW_POSTGRES_CONFIG_MAX_CONNS`, default 4), analytics (4), and coordination (16). PostgreSQL-specific settings with the SQLite profile, mixed stores, missing URLs, and a non-`exec` query mode are rejected at startup.

Other coordination settings are:

```text
LLMGW_CONFIG_POLL_INTERVAL=5s
LLMGW_COORDINATION_TIMEOUT=500ms
LLMGW_COORDINATION_RESET_ON_START=false
LLMGW_COORDINATION_STARTUP_WAIT_TIMEOUT=3m
LLMGW_LEASE_TTL=90s
LLMGW_LEASE_RENEW_INTERVAL=30s
LLMGW_COORDINATION_COMPLETION_BACKLOG=4096
LLMGW_COORDINATION_EMERGENCY_CRITICAL_MAX_INFLIGHT=4
LLMGW_COORDINATION_EMERGENCY_HIGH_MAX_INFLIGHT=2
```

The operation timeout includes connection-pool waits, row-lock waits, queries, and durable commit. The 500 ms default allows parallel admissions to serialize on a shared pool scope; the previous 50 ms default rejected valid High bursts in the local GPU/PostgreSQL test. It is a deadline, not a fixed delay or a latency SLO. Tune it against measured coordination latency and request deadlines in the target topology; explicitly configured shorter values remain supported. Admission pipelines ordered SQL statements to reduce network waits while retaining scope locks, fresh READ COMMITTED snapshots, and synchronous commit.

Lease renewal uses ordered bulk SQL and transactions of at most 256 leases. Each transaction has its own coordination deadline, bounded by the caller's context. A later failure preserves results from committed batches; the recovery barrier remains degraded until every tracked lease is reconciled. Circuit refresh serializes snapshot publication and reconciles due states with bulk SQL, so an older refresh cannot replace a newer cache. Idle half-open states require no reconciliation transaction.

Analytics inserts have a five-second write deadline. A failed batch is reported through recorder health and failure metrics; the writer continues draining its bounded queue. This prevents a database lock or stalled connection from holding new inference reservations indefinitely. Already completed responses are unchanged.

Lease renewal must not exceed one third of the lease TTL. Circuit failure windows are limited to 23h55m because durable circuit completion receipts are retained for 24 hours and accept at most five minutes of positive clock skew.

All newly created or changed policies are bounded before persistence:

| Policy field | Maximum | `0` semantics |
|---|---:|---|
| Client `MaxConcurrency` | 10,000 | client admission disabled (requests are rejected) |
| Pool `MaxGatewayInflight` | 100,000 | unlimited pool gateway inflight |
| Pool `HighPriorityReserve` | current finite `MaxGatewayInflight` | reserve disabled |
| Client `RequestsPerMinute` | 10,000,000 | RPM disabled |
| Client `TokensPerMinute` | 10,000,000,000,000 | soft TPM disabled |

PostgreSQL applies these maxima to every row. SQLite migration version 4 preserves a pre-existing `MaxConcurrency > 10,000` or `MaxGatewayInflight > 100,000` value only when an update leaves that exact value unchanged. A legacy value may be lowered directly into the supported range; any changed value that remains above the maximum, any increase, and any newly created over-maximum value are rejected. RPM and TPM have no grandfathering because those fields did not exist before version 4. The Admin HTML forms expose the same maxima and warn when editing a grandfathered SQLite concurrency value.

## Database, migration, and security ownership

Use PostgreSQL 16 or newer. Give the migration identity schema ownership and migration DDL privileges; give the runtime identity only the DML, sequence, `LISTEN`, and notification permissions required by the created schema. Do not put credentials in logs or metrics. Restrict both roles by network policy, require server verification, rotate credentials through the deployment secret mechanism, and monitor all three connection pools.

With no arguments, startup applies embedded, forward-only migrations under the PostgreSQL migration driver's advisory lock. `ErrNoChange` is success. A dirty migration, lock failure, unsupported server, or schema newer than the binary prevents the listener from binding. Production never runs `Down` automatically.

Configuration writes commit with `synchronous_commit=on`, increment one global revision, and notify `llmgw_config_changed`. Notifications are hints: each replica also polls with jitter and checks immediately after reconnect. Older snapshots are discarded. Admission compares the request's snapshot revision and API-key identity with PostgreSQL; a stale result forces one synchronous full reauthentication, authorization, policy-resolution, and admission retry.

### Separate migration Job and gateway startup

Use one image digest built from a release that supports both commands.
**v0.9.0 and older ignore these arguments and can start the normal server.**
Test the exact image before rollout with
`./scripts/test-postgres-image.sh IMAGE` on a Docker host.

| Invocation | Behavior |
|---|---|
| `/gateway` | Existing startup. SQLite is the default. PostgreSQL runs the embedded migrations before serving. |
| `/gateway migrate` | Apply PostgreSQL migrations and exit. Requires only `LLMGW_DATABASE_MIGRATION_URL`. If specified, `LLMGW_DATABASE_DRIVER` must be `postgres`. No HTTP, registration, retention, admin credentials or API key secret. |
| `/gateway serve --schema=verify` | Requires the normal PostgreSQL server configuration. Reads the schema version through the runtime pool before registering or listening. Never runs migrations. |
| `/gateway healthcheck` | Check the existing HTTP listener. |

Other arguments fail at startup. Both new commands require PostgreSQL 16+.
The migration command uses the same embedded SQL and session advisory lock as
automatic startup. Exit 0 means the target version is clean, including when
already current. Verification requires exactly one readable, clean version
row matching the binary (currently 8). A missing table, missing grant, wrong
schema, dirty flag or different version stops startup. Verification checks
migration metadata only. The analytics reconciliation below remains mandatory
during the first transition to schema 8.

**Connections and grants.** Give only the Job the direct migrator URL.
Verified startup rejects a nonempty `LLMGW_DATABASE_MIGRATION_URL`. Point
both roles at the same writable database and current schema. Grant the server
`USAGE` on the schema and `SELECT` on `schema_migrations` in addition to its
normal application and sequence privileges. Keep ownership and DDL privileges
with the migrator. Provision grants for newly created objects before startup.
For example, for the default schema after 000008, in addition to existing grants:

```sql
GRANT USAGE ON SCHEMA public TO llmgw_runtime;
GRANT SELECT ON public.schema_migrations TO llmgw_runtime;
GRANT SELECT, INSERT, UPDATE ON public.usage_daily, public.usage_clients,
    public.usage_models, public.usage_detail_retention TO llmgw_runtime;
```

Set `LLMGW_DATABASE_LISTEN_URL` to a direct, session-capable URL with runtime
privileges for config and circuit notifications. It is required operationally
when the runtime URL uses transaction pooling. Without an explicit listen URL,
verified startup uses `LLMGW_DATABASE_URL`. Automatic startup retains the old
fallback to the migration URL, which itself defaults to the runtime URL.
Polling continues if notification sessions fail.

**Order the release in the deployment pipeline.** Serialize deployments per
database. For schema 7 → 8, complete steps 1–2 of the [offline procedure](#analytics-schema-8-upgrade)
before creating the Job. A pre-upgrade hook while old writers still run is
unsafe. The standalone command checks for live registrations on clean schema
7 and refuses to proceed if any remain. Allow the migrator to read
`coordination_replicas` and let stale registrations expire normally. This
check cannot detect unregistered writers or prevent a later restart. The
operator must keep old processes stopped throughout the upgrade.
For other releases, check [binary compatibility](coordination-compatibility.md#migration-boundary)
first. A Job does not make a newer schema compatible with older binaries.

1. Create a new Job per attempt. Replace the image placeholder in both
   examples with the same pinned digest. Use `kubectl create` with
   `generateName` and capture the returned Job name.

   ```yaml
   apiVersion: batch/v1
   kind: Job
   metadata:
     generateName: gateway-migrate-
   spec:
     completions: 1
     parallelism: 1
     backoffLimit: 0
     template:
       spec:
         restartPolicy: Never
         containers:
           - name: migrate
             image: registry.example/gateway@sha256:REPLACE_WITH_DIGEST
             args: ["migrate"]
             env:
               - name: LLMGW_DATABASE_MIGRATION_URL
                 valueFrom:
                   secretKeyRef: {name: gateway-migrator, key: url}
   ```

2. Require the specific Job to reach `Complete`. On failure or timeout stop
   the release, preserve logs and check for a still-running database session
   before deciding on recovery. Do not attach HTTP probes to the Job. For
   Docker use `docker run --rm --no-healthcheck -e LLMGW_DATABASE_MIGRATION_URL IMAGE migrate`.
   Budget database timeouts, Job termination grace and CI deadlines from a
   rehearsal on restored data. SIGTERM may have to wait for a database lock.
   After cancellation the migrator will not start another migration. It lets
   an in-flight step finish its SQL and clean version write. A forced stop or SQL timeout can leave dirty
   metadata. Never force the version, automatically downgrade or roll back to
   a schema-7 writer on schema 8.
3. Check grants and, for 7 → 8, reconcile the journal with
   `psql -X -f scripts/verify-analytics-upgrade.sql` before starting the
   Deployment. Require exit 0. This one-time check is only applicable before
   any detail cleanup.
4. Add the following container settings to the normal Deployment. Retain
   server secrets, health probes and coordination settings. Exclude the
   migration secret. Keep ingress closed and retention disabled through the
   first upgrade checks. Size the server startup probe for configuration,
   registration and recovery.

   ```yaml
   image: registry.example/gateway@sha256:REPLACE_WITH_DIGEST
   args: ["serve", "--schema=verify"]
   env:
     - {name: LLMGW_DATABASE_DRIVER, value: postgres}
     # First 7-to-8 upgrade only. Restore the desired retention after checks.
     - {name: LLMGW_ANALYTICS_RETENTION, value: "0"}
     - name: LLMGW_DATABASE_URL
       valueFrom:
         secretKeyRef: {name: gateway-runtime, key: url}
     - name: LLMGW_DATABASE_LISTEN_URL
       valueFrom:
         secretKeyRef: {name: gateway-runtime, key: direct-url}
   ```

On clean schema 8, reverting to an older compatible automatic-start image
also requires restoring its original command and connection settings. Never
pass the new arguments to such an image.

### Analytics schema 8 upgrade

This [one-time exception](coordination-compatibility.md#analytics-migration-000008)
requires a planned stop/start upgrade from schema 7, including v0.7.0.
The coordination protocol remains unchanged. The registration guard cannot
detect old analytics writers. An old writer can bypass the new totals after
the migration releases its table lock.

1. Record the previous image and settings. Keep coordination settings unchanged
   and `LLMGW_COORDINATION_RESET_ON_START=false`. Check the retention value on
   every replica. PostgreSQL now defaults to 30 days even on an existing
   installation. An explicit `2160h` preserves 90 days and `0` disables cleanup.
2. Suspend automatic restarts of old replicas. Stop incoming traffic, drain
   requests and streams, then shut down all gateways gracefully. Back up the
   database and verify that the backup can be restored. Record the journal
   totals using the [release notes](releases/v0.8.0.md#migration-from-v070-to-v080).
3. For [separate migration](#separate-migration-job-and-gateway-startup),
   run the Job, check grants and reconcile before starting the server.
   Start one upgraded replica in the selected mode with
   `LLMGW_ANALYTICS_RETENTION=0` and keep
   ingress closed. Cleanup can otherwise run immediately and remove the
   evidence needed for reconciliation. In automatic mode the first replica
   applies the migration itself. Migration 000008 runs
   under the migration lock. It reads all retained requests while holding a
   share lock on `usage_requests`. Allow enough time for the scan. Configure
   default privileges for new tables or grant the runtime role the required
   SELECT, INSERT and UPDATE privileges on `usage_daily`, `usage_clients`,
   `usage_models` and `usage_detail_retention` before serving traffic.
4. Verify clean schema 8, check the daily totals against the pre-upgrade
   journal and open the authenticated Analytics page. If the pipeline has
   not yet performed the reconciliation, run
   `psql -X -f scripts/verify-analytics-upgrade.sql` from the checkout with
   libpq configured for the target database and full read access. Allow for
   a full scan and sort. Check that session timeouts allow this work.
   Require exit status zero before enabling retention
   or traffic. This one-time check compares every daily group and both
   dimensions with retained details. It rejects an existing cleanup horizon.
   Restart with the intended retention after successful validation.
5. Start the remaining upgraded replicas. Check `/coordination-readyz`,
   `/inference-readyz` and `components.analytics` in the JSON body of
   `/readyz` on each replica before reopening ingress.

If startup is interrupted, keep ingress closed and stop the candidate.
Check `SELECT version, dirty FROM schema_migrations`. For clean schema 7,
retry from step 3 after resolving the cause. For clean schema 8, restart
with cleanup disabled and repeat validation. For a dirty or unexpected
state, preserve the failed database for diagnosis and restore the verified
backup to a fresh database before retrying. Never force a version.

If checks fail, keep traffic stopped. If cleanup already ran, restore
the verified backup to a fresh database and repeat from step 3.
To return to v0.7.0, stop the upgraded
group and restore the pre-upgrade backup to a separate database. Verify
schema 7, configuration and key revocations, then start the old image against
the restored database and check readiness. Fence the other database against
writes. After traffic has resumed, first drain the upgraded group, preserve
the current database and account for every change since the backup. Restoring
the snapshot loses later changes. A manual down migration drops archived
totals and cannot restore deleted details. Never edit `schema_migrations`
to force startup.

### Rehearse the schema 8 transition

Run `make test-postgres-upgrade` with Python 3.9+, Go, Docker, Git, tar and
full history. The test builds v0.7.0 (`4633489`), the last pre-rollup commit
(`b97bd36`), v0.9.0 (`0b858cf`) and the checkout. It uses a disposable PostgreSQL 16 container
and loopback fake-vLLM. No intermediate release is required.

On a separate restore, the standalone command refuses a live v0.7.0 replica.
The verified server refuses schema 7. The standalone
command upgrades it and repeats successfully. A verified server with a
non-owner runtime role then serves alongside v0.9.0 on schema 8. The test
checks both dedicated LISTEN sessions and the coordination fingerprint.

The two schema 7 gateways alternate real requests before shutdown. The test
checks the registration fingerprint, restores a dump, interrupts startup
while waiting for the `usage_requests` SHARE lock and checks dirty-state refusal.
It upgrades the clean database, checks the journal checksum, totals, dimensions, charts and exports,
and tests both older binaries for startup refusal. It then repeats the
upgrade on a fresh restore after a v0.7.0 write. Synthetic writes on the
discarded upgraded database are intentionally absent from that restore.

Use `UPGRADE_ROWS=1000000 make test-postgres-upgrade` to increase the default
100,000 synthetic detail rows. Set `UPGRADE_TIMEOUT` (seconds, default 180)
to allow longer builds, restores and backfills. A queued writer lock
measures the stall from release of a controlled barrier through lock handoff, including scheduling
overhead. This is a proxy for the SHARE lock duration. During the blocked
startup the listener must be closed and there must be no live registration.
No inferences or recorder submissions are attempted during the outage.
This test cannot establish online throughput, drops under concurrent traffic
or safety with old writers or cleanup workers on schema 8. The SQL gate is
an operator check. The gateway does not automatically detect a bypassing
writer. Keep old processes fenced throughout.

### Priority reserve upgrade

Migration 5 adds `model_pools.high_priority_reserve` (default `0`) and the admission class on each `request_leases` row. Under the existing pool admission lock, one aggregate counts all unexpired leases and the Normal/Background subset using the same database timestamp. The authenticated class and reserve are checked against the locked database policy before allocation. Completion deletes the original lease; expiration releases capacity logically even before maintenance deletes rows. Existing leases without historical class information are conservatively backfilled as Normal.

This feature changes the coordination contract from version 2 to version 3. It requires a coordinated restart even when the reserve is initially zero:

1. Stop new inference admission at the load balancer on every replica and drain active requests.
2. Stop all version 2 processes. Apply migration 5 with the migration identity.
3. Allow old heartbeat/lease records to expire if an unclean shutdown left them active. A binary supporting the [startup reset toggle](#reset-old-replica-registrations-during-deployment) can clear incompatible heartbeat registrations after all old processes stop; it does not clear leases. Start only version 3 replicas with matching policy fingerprints.
4. Verify `/coordination-readyz`, compatible replica count and fresh configuration, then enable the reserve and restore traffic.

Do not enable the reserve while older binaries are serving: they do not enforce the low-priority subset limit. To roll back, first set every reserve to zero, stop admission, drain and stop all replicas, then apply migration down with the migration identity and restart compatible older binaries. The down migration refuses a nonzero reserve. Production does not perform this rollback automatically.

While PostgreSQL is unavailable, Normal/Background fail closed and High/Critical may use their configured **per-replica** emergency caps, additionally bounded by client concurrency. A zero emergency cap disables that class. With N replicas, the bound on newly admitted emergency requests is N × class cap, in addition to coordinated requests already running. Emergency work is not a distributed admission lease; neither the global reserve nor the global pool inflight ceiling is guaranteed during the outage or while emergency work overlaps recovery. The normal reserve applies again to new coordinated admission after all recovery barriers succeed.

Back up configuration and analytics with ordinary PostgreSQL physical or logical tooling appropriate to the selected recovery objectives. Test restoration, migration status, key revocations, and coordination-table cleanup in an isolated environment.

Coordination retention runs in a separate maintenance worker once per second. Each pass drains batches of 256 candidates per category within a 250 ms total budget, alternating admission and circuit cleanup; a full batch triggers another round. This avoids a fixed one-batch-per-minute throughput ceiling while keeping transactions and maintenance time bounded. Expiry and replay safety do not depend on physical deletion. Monitor coordination-table growth and database capacity under the intended request rate; cleanup can lag when the database is overloaded.

## Distributed semantics

Admission locks pool scopes before client scopes and uses one post-lock server timestamp. A request UUID is a durable, fingerprinted receipt: retrying an ambiguous result with identical inputs cannot debit RPM twice or allocate a second lease. Active leases enforce client and pool concurrency globally. A central scheduler renews long streams and durably retries bounded completion batches. RPM is a continuously refilled one-minute client bucket debited at admission. TPM is a soft client bucket checked at admission and debited from upstream-reported input plus output usage at completion; natural overshoot is allowed, and missing usage is observable but uncharged.

Circuit state, rolling failure receipts, generations, and half-open probe permits are global. Every upstream attempt is authorized even though routing reads a local cache. Probe capacity is shared by replicas, expired probes reopen the circuit conservatively, and stale generations cannot heal or penalize the current generation. Backend revision changes, disabling, draining, and deletion supersede unfinished permits atomically. The Admin API and HTML UI can delete clients, backends, and unreferenced pools. Client deletion cascades keys and model access; pool deletion is rejected while it has backend references. Admission scopes, circuit tombstones, and terminal receipts remain available so in-flight work can finish and ambiguous operations can be replayed safely. Deleted clients do not recreate rate state at completion.

Each process registers a random replica UUID and a fingerprint covering the coordination contract, lease timings, rate algorithm, circuit policy, and tokenization policy. Every row carries the expiry calculated from that replica's own TTL. An incompatible live replica prevents registration and reactivation. In builds with automatic upgrade support, initial registration waits within a bounded budget; incompatibility found after successful startup still latches for that process. Coordination-critical setting changes therefore require a full stop/start without overlap.

PostgreSQL retains terminal coordination receipts for the strict 24-hour replay window. SQLite/local history is process-local and bounded to 65,536 admission receipts and 65,536 circuit attempts; capacity pressure can evict terminal records early, and an evicted UUID can be evaluated again. Choose PostgreSQL when that durable replay guarantee is required.

### Compatible releases from v0.7.0

The [coordination compatibility policy](coordination-compatibility.md) fixes
contract 4 as the baseline for subsequent 0.x releases and requires compatible
coordination within each application major. With matching effective settings
and verified database compatibility, use
[rolling updates](deployment.md#compatible-postgresql-rolling-updates).
This is a release constraint, not a runtime compatibility bypass. It does not
cover the earlier contract-3 to contract-4 transition, incompatible setting
changes, or automatically make migration/startup and token-policy activation safe.

### Automatic coordination upgrades

This section applies to incompatible contracts or policy fingerprints. Compatible
binary updates follow the rolling procedure above and do not require `Recreate`.

**Available since v0.6.3:** automatic startup waiting and graceful unregister.
Released v0.6.2 does not implement either; setting
the new environment variable on that version does not add the behavior.

Recommended configuration:

```text
LLMGW_COORDINATION_STARTUP_WAIT_TIMEOUT=3m
LLMGW_COORDINATION_RESET_ON_START=false
```

The startup wait is read once and does not change the policy fingerprint. `0`
restores immediate failure on incompatibility; negative or malformed durations are
rejected. SQLite accepts this shared environment setting but does not use it.
Only the initial `idempotency_conflict` from live incompatible registrations is
retried, about once a second. Database, permission, lock, and other failures still
abort; each attempt is bounded by `LLMGW_COORDINATION_TIMEOUT` and the remaining
startup budget. Process cancellation interrupts waiting. Logs identify the wait
and its outcome without logging every poll. Waiting never deletes foreign rows.

The HTTP listener is opened **after** registration succeeds. `/healthz` and
readiness endpoints therefore cannot respond during this wait. After startup,
`/coordination-readyz` must pass on each replica, and `/inference-readyz` must pass
before inference traffic is restored. Runtime compatibility errors remain sticky;
waiting does not enable mixed incompatible policies or zero-downtime upgrades.

Graceful shutdown drains HTTP requests, completes queued lease operations, stops
heartbeats and deletes only the process's UUID with its own fingerprint before
closing PostgreSQL. If shutdown is canceled, its budget expires, or the database
is unavailable, the registration expires by its existing TTL. Crashes and forced
termination likewise rely on TTL. Rows left by v0.6.2 are not unregistered: allow
at least their remaining TTL on the first upgrade. Residual leases and replay
receipts are retained and continue protecting capacity and replay correctness.

For Kubernetes, use `Recreate` **only if this one Deployment owns every gateway
connected to the database**. Other Deployments, Jobs, systemd processes, and
external clusters must also stop; otherwise waiting correctly times out. A
Recreate rollout has downtime. This fragment assumes a 30-second gateway shutdown
grace, the default 90-second lease TTL, and the 3-minute startup wait; adapt all
budgets to your configuration and migration/provisioning time:

```yaml
spec:
  strategy:
    type: Recreate
  progressDeadlineSeconds: 600
  template:
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: gateway
          image: ghcr.io/rislanov/vllm-priority-gateway:0.10.0
          env:
            - name: LLMGW_SHUTDOWN_GRACE_PERIOD
              value: "30s"
            - name: LLMGW_COORDINATION_STARTUP_WAIT_TIMEOUT
              value: "3m"
            - name: LLMGW_COORDINATION_RESET_ON_START
              value: "false"
          startupProbe:
            httpGet: {path: /healthz, port: 8080}
            periodSeconds: 5
            failureThreshold: 60
          livenessProbe:
            httpGet: {path: /healthz, port: 8080}
            periodSeconds: 10
          readinessProbe:
            httpGet: {path: /inference-readyz, port: 8080}
            periodSeconds: 5
```

The startup probe gates liveness while the HTTP port is unavailable; readiness
must not be used as liveness. Kubernetes termination grace must exceed gateway
shutdown grace plus any preStop hook and cleanup margin. The startup probe budget
must exceed startup waiting plus migrations/provisioning, and the rollout deadline
must cover shutdown, TTL waiting, scheduling and readiness. Choose a startup wait
longer than the largest old replica TTL, including margin. No force toggle or
manual registration deletion is needed in this flow. Compose/systemd deployments
need the equivalent ordered stop-all/start-all operation; a plain container restart
does not apply changed environment variables.

### Reset old replica registrations during deployment

To deploy a new coordination policy without waiting for stopped replicas' heartbeat
TTL, set this variable in the **new gateway processes' environment**:

```text
LLMGW_COORDINATION_RESET_ON_START=true
```

The toggle works with any deployment system. It defaults to `false`; enabling it
requires `LLMGW_DATABASE_DRIVER=postgres`. Stop ingress, drain all active requests,
and stop **every old gateway process connected to this database** before enabling
it. Prevent the orchestrator from restarting old processes during the deployment.
The toggle does not stop other processes and does not support mixed-version rolling
upgrades. All new replicas must use identical coordination settings.

Deployment sequence:

1. Block new ingress and wait for active requests, including streams, to finish.
2. Stop every old gateway using the database and prevent automatic restarts.
3. Set `LLMGW_COORDINATION_RESET_ON_START=true` in the environment supplied to the
   new gateway processes, then deploy the new binary/image with matching settings.
4. Check `/coordination-readyz` on **each** new replica and inference readiness
   before restoring traffic.
5. Set the toggle to `false` in the configuration used for subsequent starts.

The variable is read at process startup, not hot-reloaded. Editing a host `.env`
file does not change an existing container's environment; a plain container
restart retains that environment. Recreate containers with the updated environment
when applying `false`. It is safe for matching replicas to use different values
of this toggle because it is excluded from the policy fingerprint.

On startup, the gateway removes only `coordination_replicas` rows with a different
policy fingerprint, then registers itself in the same transaction. Matching rows
are preserved, so multiple new replicas can start with the toggle enabled without
erasing each other's registrations. A warning is logged whenever the toggle is
enabled. A failed registration rolls back the deletion; lock/query failures abort
startup within `LLMGW_COORDINATION_TIMEOUT`.

Leases, rate buckets, circuit state, replay receipts, configuration, API keys, and
analytics are not cleared. Residual unexpired leases still count against capacity.
Heartbeat and recovery keep enforcing compatibility; they never repeat the reset.
This skips only the wait for old replica registrations, not a release's migration
or request-draining requirements.

After every new replica passes `/coordination-readyz`, restore ingress and set the
toggle back to `false` in the deployment configuration. This restores the default
startup guard for future restarts; the toggle itself is not part of the fingerprint.
For Compose, the repository passes this variable through to the gateway container;
the default Compose profile remains SQLite, so PostgreSQL configuration is still
required separately.

### Troubleshooting the startup reset

- `register PostgreSQL coordination replica: coordination: idempotency_conflict`:
  verify the new binary supports this toggle and the variable actually reaches
  the gateway process. Enabled startup logs a warning naming
  `LLMGW_COORDINATION_RESET_ON_START`. An older binary can ignore this variable;
  adding it to an older release does not add reset support.
- Lock/deadline or permission errors: startup still fails. The reset uses the
  runtime coordination connection (`LLMGW_DATABASE_URL`), not the migration role;
  it needs permission to delete replica registrations and acquire the table writer
  lock. Check database availability, role grants, blocking transactions, and
  `LLMGW_COORDINATION_TIMEOUT` before retrying.
- Incompatibility after successful startup: check for old processes that restarted
  or new replicas with different coordination settings. Heartbeat deliberately
  continues checking compatibility; the toggle is not a permanent bypass.
- Capacity remains occupied: the reset preserves leases. Complete/drain old work
  or allow its leases to expire; do not clear unrelated coordination tables.

## Outage and recovery

An admitted response or stream continues during a PostgreSQL outage. The last-known-good configuration remains readable, but Admin writes fail. Normal and Background requests receive retryable `503 gateway_unavailable`. Critical and High may use only their process-local emergency caps, additionally bounded by client effective concurrency. A zero cap disables that class. With `N` replicas, the worst-case outage admission is `N × class_cap`.

Last-known open and half-open circuits admit no local work. A last-known closed circuit may be opened by the local conservative breaker but never healed locally. Failure completions retain their original attempt ID, outcome, and timestamp for replay; events older than the fixed 24-hour receipt window are discarded.

Recovery is complete only after database ping, replica compatibility check, fresh configuration load, lease reconciliation, failure replay, and circuit refresh. Database failures and the coordinator's own timeout latch degraded state at occurrence, including failures while reading query results. Cancellation of an individual caller does not change shared database health. A later successful worker operation cannot clear the latch, and a recovery barrier waits for any active failure replay. A confirmed writable-primary revision lower than the highest revision previously observed is a permanent consistency fault: keep coordination unavailable and reject emergency work until an operator resolves the history.

`synchronous_commit=on` guarantees local WAL durability only unless synchronous standbys are configured. HA operators own synchronous replication, quorum availability, promotion policy, and fencing of the former primary. Validate that losing synchronous durability blocks commits instead of silently weakening them.

If a promotion or restore may have lost acknowledged commits, do **not** use ordinary recovery. Stop ingress and every gateway, fence the old history, reconcile configuration including acknowledged key revocations, and drain or terminate old upstream work before starting a new deployment. Record the provider guarantee or PostgreSQL synchronous-standby and fencing configuration in acceptance evidence.

### Request size admission

Migration 000007 adds request size policy and reservation accounting. The coordination contract advances from 3 to 4. Drain ingress and stop the old replicas before starting the upgraded group with matching normal and emergency tokenization policies. Wait for strict coordination readiness on each replica. Before downgrading, disable new admissions, drain active reservations and the coordination contract, then stop upgraded replicas before starting older binaries. The down migration refuses to remove active token reservations or an unfinished coordination contract.

Normal admission locks the pool and client scopes in one transaction, checks unexpired outstanding reservations, and writes the lease and receipt atomically. A pool disabled after admission can still have outstanding token leases. Replica-local emergency token reservations are independent of the database and survive coordination recovery until their owning requests finish. During the overlap, the bookkeeping bound for unchanged policies is the shared pool cap plus the sum of replica emergency caps. GPU usage can differ from these estimates. The normal outstanding gauge is a sampled cluster value on each replica. Deduplicate samples by pool and monitor emergency outstanding by replica. See [request size admission](operations.md#request-size-admission).

## Readiness and tests

| Endpoint | Semantics |
|---|---|
| `/readyz` | HTTP 200 after startup; reports `degraded`; `configuration` reflects the coordination/config-freshness result, while `analytics` is evaluated independently |
| `/inference-readyz` | Load-balancer signal; HTTP 200 when an eligible backend and applicable normal or emergency capacity can serve |
| `/coordination-readyz` | Strict distributed-admission gate; HTTP 503 unless coordination, replica compatibility, config freshness, and circuit refresh are current |

The default unit suite requires no PostgreSQL. Real database tests are opt-in and use a dedicated disposable database because they reset gateway tables:

```bash
LLMGW_POSTGRES_TEST_DSN='postgres://...' make test-postgres
make test-postgres-docker
LLMGW_POSTGRES_TEST_DSN='postgres://direct/...' \
LLMGW_POSTGRES_POOLER_TEST_DSN='postgres://pgbouncer/...' make test-postgres-pooler
```

An optional `LLMGW_POSTGRES_PRE16_TEST_DSN` pointing at a disposable PostgreSQL
15-or-older instance exercises the startup version gate. The ordinary PostgreSQL
target also checks concurrent migration startup, dirty-migration refusal, and a
committed `LISTEN/NOTIFY` reload. None of these opt-in tests run in default CI.

The pooler target requires transaction-mode PgBouncer with prepared-statement tracking disabled and verifies server-backend reassignment across transactions, not merely a successful ping. The HA history contracts are additionally selected with `LLMGW_POSTGRES_HA_TEST_DSN` (the writable endpoint under test) and optional `LLMGW_POSTGRES_HA_MIGRATION_DSN` (a direct connection).

Standalone tests do not establish failover safety. Production acceptance must additionally prove acknowledged lease/RPM state and API-key revocations survive the actual promotion topology while the former primary is fenced. The repository’s HA tests verify retained and deliberately regressed database histories at the application boundary; the operator’s failover harness remains responsible for causing promotion and proving fencing.
