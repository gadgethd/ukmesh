# DB Lifecycle

## Rules

- `backend/src/db/schema/base.sql`
  - only cheap, idempotent base schema work
- `backend/src/db/migrations.ts`
  - runs additive versioned migrations
- historical backfills must not run on backend startup

Existing shipped migrations remain immutable. Migration 059 includes a historical
observation-ledger backfill; budget that one-time work in the isolated upgrade
rehearsal described in [RAM ingestion](ram-first-ingestion.md). The schema-only
rule applies to new migrations and does not erase historical data work.

## Use the right layer

### Base schema
Use for:
- table creation
- index creation
- safe `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`

Do not use for:
- whole-table `UPDATE` backfills
- historical recomputation
- data repair

### Migrations
Use for:
- additive schema changes that need one-time application
- constraints or indexes that belong to a versioned rollout

### Backfills / maintenance jobs
Use for:
- recomputing derived packet fields
- rebuilding link tables
- recalculating historical summaries

Run historical work deliberately during a low-traffic window. For example,
on an isolated development stack, build the current backend image and
reconstruct bounded stats rollups without restarting its API:

```bash
docker compose build backend
docker compose run --rm --no-deps backend node dist/tools/backfillStatsRollups.js --apply
```

Production uses the approved immutable backend digest and the
[release procedure](runbook-release-rollback.md); do not build over a deployed
release.

`backfillStatsRollups` uses independent daily/24-hour slices and monotonic
upserts, so a live ingest write cannot be replaced by an older candidate. It
defaults to the same 31 calendar dates used by the longest-hop API and the
eight-day observer-window retention boundary. It is idempotent; use
`--daily-days` or `--observer-days` only when an operator intentionally wants
a different bounded window.

The hourly chart rollup uses a persisted cursor and a pinned end time. Each
historical hour, its replacement aggregate rows, and its next cursor commit in
one transaction. `--hourly-days` defaults to eight; interruption can therefore
resume without skipping or double-counting a slice.

## History contract and retention inventory

The configured packet-content retention target is 30 days. With the reviewed
policies enabled, Timescale drops complete
chunks, while the health worker deletes exact expired rows from the partial
boundary chunk in deterministic 25,000-row batches; new packet chunks are one
day. Content-free path reconstruction reads `packet_paths`, so it continues
after the source packet expires. Status samples retain 30 days and neighbor
samples seven days. Privacy-filtered aggregates, model parameters, current
node/link/coverage state, and privacy state remain longer lived.

Run the exact, read-only inventory before considering compression or deletion:

```bash
docker compose exec backend node dist/tools/dataLifecycle.js
```

It reports exact expired rows, expired/compressed Timescale chunks, relation
bytes, oldest/newest timestamps, and the affected features for every target.
The inventory can be expensive by design; run it away from peak ingest.
It also reports the actual Timescale job configuration, `scheduled` state and
whether each retention job matches the current policy. A declared compression
capability does not show that a compression job is scheduled or any chunk is
compressed.

Migration 050 declared 180 days for status samples; the current application
policy and bounded cleanup specify 30 days. Retained databases can therefore
report that mismatch. The apply command uses `if_not_exists`: it creates a
missing job and preserves an existing job's interval and scheduling state.
Changing an existing interval or enabling a disabled job requires a separately
reviewed per-table lifecycle operation with the receipt and allowlist gates
below. Record the actual state during upgrade/rollback rehearsal.

Compression and retention are separate, table-at-a-time changes. Migration
050 declares Timescale retention policies for packets, status samples, and
neighbour samples. The base schema previously removed the packet policy during
schema initialization; it no longer does. If a policy is absent, use the
receipt-gated apply command below after verifying a named backup and completing
an isolated restore drill. Compression remains a separate receipt-gated
operator action. The application fails startup when an enabled core lifecycle
action omits a required target.

Each gated per-table apply command requires:

- a named, fresh database backup;
- a signed restore receipt verified within the configured receipt age (seven
  days by default);
- the target in `DATA_LIFECYCLE_RETENTION_TARGETS` for deletion or
  `DATA_LIFECYCLE_COMPRESSION_TARGETS` for compression;
- the action flag set to `true`; and
- an exact per-table approval argument.

The receipt path, detached signature, and verification key are mounted into
the backend as `DATA_LIFECYCLE_RESTORE_RECEIPT_PATH`,
`DATA_LIFECYCLE_RESTORE_RECEIPT_SIGNATURE_PATH`, and
`DATA_LIFECYCLE_RECEIPT_VERIFY_KEY_PATH`. Confirm those files are from the
completed isolated restore drill before proceeding. The signed receipt contains
the backup identifier and restore checks.

First inspect the read-only inventory and record the named backup and restore
receipt for the change:

```bash
docker compose exec backend node dist/tools/dataLifecycle.js
```

After approval, enable the reviewed core retention windows with one explicit
command per table. The packet content and status telemetry windows are 30 days
in the current repository policy; neighbour telemetry is seven days.
`packet_paths` is never a retention target:

```bash
docker compose exec -e DATA_LIFECYCLE_RETENTION_ENABLED=true backend node dist/tools/dataLifecycle.js \
  --apply-retention --target=packets \
  --approve=apply-data-lifecycle-retention-packets
docker compose exec -e DATA_LIFECYCLE_RETENTION_ENABLED=true backend node dist/tools/dataLifecycle.js \
  --apply-retention --target=node_status_samples \
  --approve=apply-data-lifecycle-retention-node_status_samples
docker compose exec -e DATA_LIFECYCLE_RETENTION_ENABLED=true backend node dist/tools/dataLifecycle.js \
  --apply-retention --target=node_neighbor_samples \
  --approve=apply-data-lifecycle-retention-node_neighbor_samples
```

Apply compression per table after checking the inventory and database/WAL
headroom. The reviewed policy compresses packets, path rows, and status after
14 days, and neighbour samples after one day:

```bash
docker compose exec -e DATA_LIFECYCLE_COMPRESSION_ENABLED=true backend node dist/tools/dataLifecycle.js \
  --apply-compression --target=packets \
  --approve=apply-data-lifecycle-compression-packets
docker compose exec -e DATA_LIFECYCLE_COMPRESSION_ENABLED=true backend node dist/tools/dataLifecycle.js \
  --apply-compression --target=packet_paths \
  --approve=apply-data-lifecycle-compression-packet_paths
docker compose exec -e DATA_LIFECYCLE_COMPRESSION_ENABLED=true backend node dist/tools/dataLifecycle.js \
  --apply-compression --target=node_status_samples \
  --approve=apply-data-lifecycle-compression-node_status_samples
docker compose exec -e DATA_LIFECYCLE_COMPRESSION_ENABLED=true backend node dist/tools/dataLifecycle.js \
  --apply-compression --target=node_neighbor_samples \
  --approve=apply-data-lifecycle-compression-node_neighbor_samples
```

Measure query CPU, ingest WAL, and storage after cold-chunk compression. Check
the read-only inventory and Prometheus chunk/byte gauges after each change.
Set the production configuration flags only after every required core target
is present; missing targets make the application fail closed.

## Expired forensic data

Enforce the reviewed retention policies before admitting production reads.
Content removed by those policies is restore-only. API windows do not replace
cleanup: channel history still has a 90-day query upper bound, while its content
retention target is 30 days. Confirm expiry using the inventory rather than
assuming a route alone enforces that target. For forensic access, restore a named backup that
predates the expiry into an isolated restore environment, keep the database and
application read-only, disable MQTT ingest and all background writers, and
limit access to the authorized investigation. Never restore old data over the
production database or reconnect an isolated forensic copy to public APIs.
The backup and restore workflow is documented in
[`runbook-backup-restore.md`](runbook-backup-restore.md).

Prometheus tracks retained hypertable bytes/chunks, expired chunks,
compression-overdue chunks, and host free-space trends. Follow the matching
first-response steps in [`operations.md`](operations.md) for growth,
retention, compression, or disk exhaustion alerts.

Hypertable retention uses a Timescale policy. Row-table deletion is bounded and
performed by the health worker only for targets explicitly listed in
`DATA_LIFECYCLE_RETENTION_TARGETS`. Failed/pending owner alert deliveries are
not discarded while they remain retryable. Owner packet-sharing deliveries
follow the same rule and retain their bounded relay payload for 30 days after
they reach a terminal status.
Public-feed delivery rows follow the same rule and retain their bounded public
packet envelope for 30 days after reaching a terminal status.

Compression state is migration-defined: `packets`, `packet_paths`, and
`node_status_samples` compress after 14 days (matching the reviewed live
setting), while seven-day `node_neighbor_samples` compress after one day.
`packet_paths` is compression-only and is rejected by the retention registry.
At the audited 10,000–23,000 path rows/day and roughly 1 kB/uncompressed row,
uncompressed growth would be about 3.6–8.4 GB/year; alert if the 30-day row-rate
or bytes/row exceeds that reviewed band, or if any path chunk older than 15 days
is uncompressed.

Owner/private packet content uses the same 30-day hard boundary. An owner export
must be completed before enabling deletion if older raw evidence is required.
Removing raw data is irreversible without the named restore; turning the flag
off stops future policy runs but does not recreate deleted chunks.

## Startup guarantee

Backend startup should be safe against a production-sized database. If a change can lock or scan large tables, it does not belong in startup schema init.

## Compose deployment

The one-shot `db-migrate` service must complete before application startup.
The base application Compose file uses separately managed infrastructure; the
CI overlay supplies owned TimescaleDB, Redis and Mosquitto for its empty-volume
smoke. The contributor helper uses its own isolated Compose file. Production
follows the immutable [release runbook](runbook-release-rollback.md).
The migration tool applies only
unrecorded files from `backend/src/db/migrations/`; after a successful run it
exits with no changes on later deploys.

The runner refuses to create `public.schema_migrations` on a non-empty database
unless the caller supplies the exact bootstrap approval:

```text
MIGRATION_BASE_SCHEMA_BOOTSTRAP_APPROVAL=bootstrap-ledger-from-base-schema
```

That path exists because a fresh volume is seeded from
`backend/src/db/schema/base.sql` by the database init hook, so the first runner
pass legitimately sees a non-empty database with no ledger. The approval is not
a bypass: the runner also requires the database's relations and schemas to match
the shipped `base.sql` exactly, and refuses (naming the differences) on any
missing relation, any extra relation or schema, or when `base.sql` is not
present in the image. An accepted bootstrap is recorded permanently in
`schema_migration_compatibility` as `schema/base.sql` / `bootstrap-base-schema`
together with the file's SHA-256, so the ledger's origin stays auditable.
`docker-compose.ci.yml` sets it for the empty-volume
smoke; no deployment sets it. Never add it to a production `.env` — a real
database that lost its ledger must be restored or reconciled deliberately, not
bootstrap-approved.

`scripts/bootstrap-backend-roles.sql` and `scripts/bootstrap-reader-roles.sql`
create the roles that `072_backend_grants.sql` requires. An operator runs both
before the first migration on a new database; the CI overlay mounts them into
the same init hook so the empty-volume smoke exercises the real grant path
instead of skipping it.

On a fresh split-role install, apply the named main-database runtime grants after
the last migration and before starting the application processes. The grant
script is safe to repeat in a transaction. The upgrade guide gives the command
and role requirements. [Upgrade procedure](upgrade-2.0.md#owner-authorization-and-configuration)

Existing production services keep `DATABASE_SKIP_SCHEMA_INIT=true`, so they do
not repeat base-schema DDL during ordinary startup. For a manual migration run,
use `docker compose run --rm db-migrate` and inspect its output before starting
new application containers.

A database that already ran the P1 schema moves does not replay the historical
row-fence file: `074_prefix_visibility_row_fence.sql` is recorded as
`superseded-post-move` (with the observed catalog shape in
`schema_migration_compatibility.evidence`) because `087`/`113` moved its targets
into `ops`/`core` and `108`/`128` left views at the public names. The run then
continues to `134_reassert_prefix_visibility_fence.sql`, which installs the same
fence on the post-move relations. A pre-move database still executes 074. See
`backend/src/db/migrations/README.md`.

## Production network-label cutover

The historical `teesside` and `northeast` labels remain read-compatible until a deliberate cutover. Start with a non-mutating audit:

```bash
scripts/unify-networks.sh audit
```

Before applying, stop or upgrade every writer, create and verify a database/volume snapshot, and record its identifier. The apply command refuses to run if a legacy-labelled packet arrived in the last 15 minutes, if confirmation is absent, or if no backup reference is supplied:

```bash
CONFIRM_NETWORK_UNIFICATION=ukmesh \
BACKUP_REFERENCE='snapshot-2026-07-11T1600Z' \
scripts/unify-networks.sh apply
```

The workflow preserves sighting intervals, updates status history in 50,000-row commits, rewrites packet chunks individually, restores the prior compression-policy state after interruption, and records progress in `network_unification_runs`. Re-running with the same `NETWORK_UNIFICATION_RUN_ID` is safe. Run `scripts/unify-networks.sh verify` after any interrupted maintenance.

The relabel discards the distinction between historical production labels and is not logically reversible. Rollback means stopping all writers, restoring the snapshot named by `BACKUP_REFERENCE`, restoring the matching application version, and only then reopening ingest. Do not attempt a reverse `UPDATE`: the original label cannot be reconstructed reliably after unification.
