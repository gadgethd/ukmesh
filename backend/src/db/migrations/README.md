# Migrations

Place additive, versioned SQL migrations here. Do not put whole-table historical backfills in this folder.

`153_node_lookup_heap_locality.sql` performs one bounded physical layout
upgrade of `core.nodes` using its existing normalized lookup index. It preserves
row values and adds no index. The migration owner uses a 5-second lock timeout
and 60-second statement timeout; failure rolls back atomically. Later DEV bulk
imports finalize layout in `sample:prepare`, after loading and convergence.
This is explicit initialization/import maintenance, not a runtime clustering loop
or a guarantee that later writes will preserve physical order indefinitely.

For the [main upgrade](../../../../docs/runbook-migrate-ukmesh-1-to-2.md), compare full
filenames. Both `170_private_repeater_display.sql` and `170_device_observers.sql`
must be recorded even on a site that already applied 171. Migration
`183_owner_setup_name.sql` adds the same nullable column as the separate
owner database bootstrap in `../owner-auth.sql`.

The immutable `016_private_prefixes.sql` has a PostgreSQL ambiguity in its
historical rollup query. Environments that already applied it retain and verify
its checksum. A completely empty database records an explicit
`superseded-empty` disposition and receives the schema-only replacement in
`026_private_visibility_schema.sql`. A non-empty database with 016 pending
fails closed unless it has the shipped sibling
`016_stale_mqtt_observer_cleanup.sql`, both reviewed replacements are present,
and the operator supplies the exact one-time approval:

```text
MIGRATION_016_PRIVATE_PREFIXES_APPROVAL=supersede-016-and-017-with-authoritative-privacy-and-026
```

That path records `superseded-existing` for the two historical rewrite files
and installs the prefix trigger/schema replacement in 026 before new code can
start. Authoritative public query predicates validate path framing and consult
the small current private-prefix table for both old and new packets, so no
compressed Timescale history is rewritten. The original all-row topic rewrite
is also intentionally not run; request filtering derives the legacy topic
prefix from `packets.topic` when the materialized prefix is empty. The runner
never silently skips the migration. The resulting disposition for both 016
files, 017, and 018 is recorded in `schema_migration_compatibility`.

## Post-move supersession

`074_prefix_visibility_row_fence.sql` ships on `main` and is merged into the
schema-split branch, where the privacy cluster has already moved: `087` moved
`public_visibility_state` to `ops`, `113` moved `private_node_prefixes` to
`core`, and `108`/`128` left read-only views at the old public names. On such a
database the historical file cannot execute (`ALTER TABLE` and `CREATE TRIGGER`
against a view both fail), while `134_reassert_prefix_visibility_fence.sql`
installs the same fence on the post-move relations.

The runner therefore records `superseded-post-move` for 074 — but only when the
catalog proves the move happened: `ops.public_visibility_state` and
`core.private_node_prefixes` are tables, and `public.public_visibility_state` /
`public.private_node_prefixes` exist as views. A pre-move database (the public
names are still the real tables) still runs 074 exactly as shipped, and a
half-moved database runs it too rather than assuming the fence is in place. If
the post-move shape is present but 134 is absent from the tree, the run fails
closed instead of skipping the fence.

Why it was skipped is stored in
`schema_migration_compatibility.evidence` (reason, observed relation kinds,
replacement), next to the `superseded-post-move` ledger row written in the same
transaction. `src/db/migrationSupersession.integration.test.ts` proves both
paths against a real database.

## Storage migration

Migrations 172–182 install the earlier compression defaults, ledger cadence,
compact packet store, lookup indexes and optional analytics and delivery maintenance. Running
the migrations alone leaves `mesh.packets` as the source of truth. Follow the
[storage guide](../../../../docs/storage-migration.md) for the explicit copy,
comparison, cutover, grants and rollback. After cutover `mesh.packets` is a
writable view. New migrations that change packet columns must handle both
layouts and update the projection, write adapter and copy checks together.

## Main and DEV migration history

Both branches shipped filenames starting with 136, 137 and 138. The runner
accepts the exact pairs listed in `migrations.ts`. Main's radio and owner grants
under 136 and 137 have the same executable SQL as DEV's 157 and 158. Both paths
can replay those changes safely.

If Main's `138_rollup_privacy_dimension.sql` already ran, the database keeps
its nine-column hourly rollup key. A seven-column database keeps its key and
records the exact Main file checksum with `retained-legacy-rollup-key` in
both ledger tables. The runner checks that each ledger agrees with the actual
key. The packet writer and hourly rebuild use the key that exists. Public
chart snapshots use privacy-filtered packet reads in both configurations.
`npm run stats:parity-audit -- --network ukmesh --include-private` compares
unfiltered hourly counts on either key. The public comparison certifies only
the expanded key after privacy materialization catches up.

Run `npm run test:migration-integration` with an owned loopback TimescaleDB
fixture to check clean bootstrap, both histories, ingest, hourly rebuild, and
the prior writers' conflict targets. The release rehearsal must also start
the actual previous production images against the restored, upgraded schema.

### Retained index builds

The runner stages pending migrations 143, 153, 155, 156 and 164 by their original
filename and checksum. Existing ledger entries are preserved. Ordinary tables
use concurrent index builds. Timescale hypertables use one transaction per
chunk, which can block writes on the chunk being indexed. Measure concurrent
ingest and map reads on the retained-size fixture before promoting a release.
A conflicting index definition stops the migration. A matching interrupted
index is rebuilt on retry. Each step limits lock acquisition to one second and
execution to sixty seconds, respecting stricter session limits.

Migration 153 refreshes planner statistics. Schedule the optional heap
reordering separately in an approved maintenance window if measured reads
justify the exclusive lock. Inspect `execution_mode = 'online-staged'` in
`public.schema_migrations` for the staged path.
