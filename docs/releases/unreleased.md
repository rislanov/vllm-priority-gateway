# Unreleased

For the latest published changes and upgrade instructions, see
[v0.9.0](v0.9.0.md#upgrade-from-v080).

## PostgreSQL deployment

The same image now supports a [standalone migration Job and verified server](../postgresql-production.md#separate-migration-job-and-gateway-startup).
No-argument startup and health checks are unchanged. Unknown arguments now
fail instead of silently starting the server. Check any custom entrypoint
arguments before upgrading. Schema 8 and the coordination policy are unchanged.
Upgrades from schema 7 still require a full stop, backup and reconciliation.
