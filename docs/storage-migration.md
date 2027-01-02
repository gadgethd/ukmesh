# Compact packet storage and historical analytics

UKMesh keeps one reception per observation. `mesh.packets` remains the application contract. A migration installs an empty second store. Only the explicit, verified maintenance command switches the contract to that store. A normal backend start never copies or discards historical packets.

See the [Dev measurements](performance/storage-20270102.md), [lifecycle controls](db-lifecycle.md) and [backup and recovery guide](runbook-backup-restore.md). Commands below use the database owner on an owned loopback Dev target. Use a protected environment for connection strings and keys. Keep them out of logs, command arguments and runtime containers.

| Task | Where to start |
| --- | --- |
| Check the installed Dev layout | [Live checks](#live-read-and-reconnect-checks) and [job controls](#dev-ledger-controls) |
| Rehearse a migration from the old table | [Take a signed snapshot](#dev-recovery-point), then [restore and test it](#one-command-migration-rehearsal) |
| Switch another managed Dev copy | [Upgrade procedure](#upgrade-and-rehearsal) and [recovery by stage](#recovery-by-stage) |
| Estimate disk requirements | [Refresh the capacity estimate](#refreshing-the-capacity-estimate) |
| Test more receivers | [Broker test](#observer-traffic-through-the-broker) and [concurrent archival](#archiving-while-new-receipts-arrive) |
| Add off-site recovery without S3 | [Use a separately mounted destination](runbook-backup-restore.md#daily-publication-with-weekly-and-monthly-retention) |

## What is shared

```mermaid
flowchart TD
  A["One received MQTT packet"] --> B{"New observation UUID?"}
  B -->|No| C["Acknowledge retry"]
  B -->|Yes| D["Record reception, ledger entry and permanent guard"]
  D --> E["Receiver, arrival time, signal, frame, topic and path"]
  D --> F{"Supported identity and exact payload?"}
  F -->|Yes| G["Reference one shared payload version"]
  F -->|No| H["Keep payload on this observation"]
  E --> I["mesh.packets view"]
  G --> I
  H --> I
  D --> J["Eligible multibyte path and fact"]
  J --> K["Indefinite path history"]
  K --> L["Privacy-checked daily summaries"]
```

The ledger and observation writes commit together. Each distinct reception keeps its own frame even when it points to the same body. A reader can reconstruct the original packet until packet expiry. A path remains useful after the packet body has gone.

| Relation | Meaning and invariants |
| --- | --- |
| `packet_store.bodies` | One payload version for an exact network, 32-byte wire UID, identity version, packet type and JSONB serialization. The fingerprint selects a candidate. A full comparison authorizes sharing. |
| `packet_store.packets` | A daily Timescale hypertable. Each reception has its timestamp at PostgreSQL precision, observation UUID, receiver, source, signal, routing, frame, MQTT topic, identity provenance, privacy flags and any inline content. |
| `packet_store.nodes`, `packet_store.topics` | Database-local 32-bit IDs for exact strings. Mutable public identities and aliases cannot reinterpret recorded values. |
| `mesh.packets` | After the switch, a view in the original column order with the original defaults and permissions. Privacy classification runs before the multibyte fact trigger and the storage writer. The old public and identity projections are rebound in the same transaction. |
| `mesh.packets_by_hash(text[])` | An invoker-rights lookup for existing readers. It uses the original text comparison until cutover. Afterwards, standard uppercase hashes compare by binary UID and aliases compare by exact text. Callers must still enforce their normal network, time and privacy predicates. |
| `mesh.packet_paths` | Independent, content-free path history with no expiry policy. Stable observation UUIDs distinguish simultaneous receptions and differing routes. The legacy uniqueness rule still covers missing receivers or missing UUIDs. |
| `mesh.multibyte_path_facts`, `analytics.decoded_multibyte_paths` | The decoder may write text arrays. An optional bounded job converts complete arrays to integer dictionary keys. The chart reader resolves only the winners, retaining order, repeats and nulls. |
| `analytics.path_days`, `analytics.visible_path_days` | Counts by network and closed UTC date. The readable view enforces the current privacy generation, completed materialization and an idle packet privacy queue. |
| `core.owner_packet_share_delivery_history` | Resolves any packed terminal delivery to its exact payload. Claimable rows keep inline content and the existing delivery, retry and grant checks. |

Packet UID alone cannot identify shared content. The same UID can have multiple raw frames and multiple decoded payload versions. Unknown versions, missing identity fields, SQL null payloads and digest collisions retain their original values inline. A JSON null remains a value. The binary frame codec tracks upper and lower case and falls back to exact UTF-8 bytes for mixed case and malformed strings. A canonical uppercase hash is reconstructed from its UID. Every other hash has its own lossless encoding.

The historical worker updates the narrow, directly updatable `packet_store.maintenance_packets` view, matching numeric endpoints. Runtime roles have no direct access to saved bodies or dictionaries. The UI and the owner APIs continue to use the logical packet shape. Ad hoc operations requiring physical chunks, indexes, `ctid`, `COPY FROM`, `TRUNCATE` or table DDL must use the actual hypertable. Resolve it with `physicalTable` or inspect `timescaledb_information.hypertables` and `packet_store.cutover`. A staged database contains **two** physical tables named `packets`.

The Spam Watch analyzer loads the shortest eligible routes once per network per run. It selects votes for each incident separately. The current privacy and materialization checks still run in the database and the normal publication fence still applies. The full Dev overlay allows 45 seconds for this background analysis over replayed history. The default outside this overlay remains five seconds. Check the logged analysis status in addition to HTTP readiness.

## Reception and retry identity

The wire UID groups transmissions. The observation UUID belongs to a single reception. In durable MQTT intake a timed packet uses a UUIDv8 derived from a domain-separated SHA-256 digest of the network, topic and **original MQTT bytes**. The packet timestamp must parse as a positive number or date. The broker preserves those bytes on redelivery. A change to the timestamp, receiver, raw frame, path, direction or signal yields a separate receipt even when the UID matches. Only the application derives this UUID. An ID supplied in JSON cannot claim another receipt.

The broker DUP probe checks that UUID in the permanent observation guard. The writer also arbitrates the UUID in the transaction, even for an unflagged retry or a process restart. An existing receipt must not emit a second durable live event, advance the counts, enqueue a second delivery or repeat link work. Sequences can have gaps. Older rows keep their original UUIDs. Drain the broker before switching writers because a historical randomly generated ID cannot be derived from a redelivery.

The stored observation time remains the application's reception time. The publisher's clock affects identity only. It cannot move writes across retention boundaries. A decoded packet's inner message timestamp is independent of the MQTT timestamp. Re-serialising a timed envelope, even by changing whitespace, produces a distinct receipt. An exact byte repeat with the same timestamp is indistinguishable from a retry. Producers should send a distinct timestamp for each sighting.

Packets lacking a usable timestamp retain the 120-second in-process check. A flagged retry also checks retained packets over 30 days. Both comparisons include the raw frame, RSSI and SNR alongside packet hash, receiver, network, topic, direction, route and path. Identical untimed events still cannot be distinguished in those windows.

A status with a usable publisher timestamp takes a transaction advisory lock for the node and sample time, even without MQTT DUP. The next statement uses a fresh READ COMMITTED snapshot and checks the network and complete sample, including stats and radio, before inserting. A corrected reading at the same time remains separate. If two lock keys collide, only the wait changes. The equality check still uses the actual values. Untimed live messages use arrival time. Earlier duplicate samples remain in history.

## Lookup of compressed packets

Migration 182 separates the binary UID and exceptional text searches into disjoint branches. This lets Timescale use its sparse index on compressed chunks. Only exceptional spellings enter `packet_store.hash_aliases`. An insert or a change to a stored hash or time advances the fingerprint's last observation. The directory filters misses. Every candidate still has to match the original text. A stale key or a collision can add work without changing the result. During the copy a sentinel enables all legacy text lookups and the staged keys remain hidden.

On an already switched database the migration briefly fences writes while seeding the directory. Allow five seconds to acquire the lock and 90 seconds for a statement. A timeout rolls the migration back. Drain the writer and retry. The copy check, rehearsal, switch and active verification check the trigger and every exceptional hash. A missing or stale key blocks the switch. Before switching, repeat the affected hourly backfill with `--recheck` and re-run verification. If an active directory fails validation, pause writes and investigate the trigger and retention state before rebuilding from the retained rows. Never invent a public spelling from a UID. The shared body cleanup job also removes obsolete keys under the same oldest-retained-row fence.

## Compression and retention

| Data | Compress closed chunks after | Retention |
| --- | ---: | --- |
| Packet observations | 3 days | 30 days of packet content |
| Packet paths | 7 days | Indefinite |
| Status samples | 3 days | 30-day application target. Some installations have an older 180-day job. |
| Neighbour samples | 1 day | 7 days |

A chunk becomes eligible when its **end** passes the threshold. Chunk width and job cadence add delay. New packet and status chunks use a one-day default. Existing chunk boundaries remain intact. Migration 172 edits the shipped 14-day ages only on empty or paused policies. It preserves custom policies and job state. Use the signed, per-table commands in [DB lifecycle](db-lifecycle.md) for populated, scheduled installations. Never enable retention to measure compression.

A chunk drop bypasses row triggers. A separate bounded body cleanup takes the writer lock without waiting and only removes content older than both 30 days and the earliest retained observation. It checks up to 25,000 bodies per pass. Every shared write locks its body and advances its latest timestamp monotonically. An isolated, stale reception or a paused retention policy can consequently delay orphan collection. The worker also invokes cleanup during boundary pruning. It never removes a node dictionary needed by historical paths.

## Dev recovery point

The managed sample databases are `meshcore` and `meshcore_owner_auth` in `ukmesh-sample-db`. `scripts/storage/dev-snapshot.sh` exports a read-only, repeatable-read snapshot for each baseline and its corresponding custom-format dump. The two databases have independent snapshots. Pause writers if a coordinated point is required. The helper uses 32 MiB encrypted CMS parts, a detached signature over the manifest and a plaintext checksum after decryption. It requires Docker, PostgreSQL client tools in the container, GNU coreutils, Bash, OpenSSL and jq.

Use distinct private signing and decryption keys in a mode-0700 directory outside the checkout and archive. For an initial local drill, provision new keys once in a fresh directory. Keep protected recovery material separately from the database host.

```bash
umask 077
export DEV_STORAGE_KEYS="$HOME/.local/share/ukmesh-dev/keys-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -m 700 "$DEV_STORAGE_KEYS"
openssl req -x509 -newkey rsa:3072 -nodes -days 365 -subj '/CN=UKMesh Dev recovery/' \
  -keyout "$DEV_STORAGE_KEYS/decrypt.pem" -out "$DEV_STORAGE_KEYS/encrypt.pem"
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out "$DEV_STORAGE_KEYS/sign.pem"
openssl pkey -in "$DEV_STORAGE_KEYS/sign.pem" -pubout -out "$DEV_STORAGE_KEYS/verify.pem"
mkdir -p -m 700 "$HOME/ukmesh-dev-recovery"
snapshot="$HOME/ukmesh-dev-recovery/before-$(date -u +%Y%m%dT%H%M%SZ)"
scripts/storage/dev-snapshot.sh create "$snapshot"
scripts/storage/dev-snapshot.sh verify "$snapshot"
```

Restore only to a separate, disposable PostgreSQL cluster with the same PostgreSQL and TimescaleDB versions. Supply the original grant roles before restore. In Dev these include the backend, reader, monitor and companion roles present in the source ACLs. Use non-login placeholders for extra readers. Do not export role passwords. Do not expose the cluster beyond loopback. The helper only accepts container names starting with `ukmesh-storage-rehearsal-` and database names starting with `storage_restore_`. It creates fresh databases, invokes the Timescale pre/post-restore hooks, pauses jobs, runs ANALYZE and compares the baselines. A name collision stops the restore.

```bash
scripts/storage/dev-snapshot.sh restore "$snapshot" "$rehearsal_container" storage_restore_before
```

Record the matched baseline, migration ledger, indexes and job state. A database-only restore does not exercise the broker, Redis, health data, configuration or companion services. It cannot issue the full application restore receipt or authorize remote pruning.

## One-command migration rehearsal

Use a signed, **pre-upgrade** Dev pair with the original physical `mesh.packets`, a populated UTC benchmark window and a new, private results directory. The command runs from the repository root. By default it takes the database and application images from installed Dev. Before a rollout, set `TEST_STORAGE_IMAGE_ID` to the immutable local candidate ID built from this checkout. The helper never switches the running stack.

```bash
export TEST_STORAGE_AUDIT_AT=2026-11-27T23:13:57.546Z
TEST_STORAGE_IMAGE_ID="$(docker image inspect --format '{{.Id}}' "$candidate")" \
  scripts/storage/check-migration.sh "$pre_upgrade_snapshot" "$new_results_directory" \
  --approve=isolated-storage-migration
```

The script creates a fresh internal Docker network with no published ports and one disposable TimescaleDB instance. It restores both databases, checks the signed baselines, applies the migrations and grants twice and checks owner access. It profiles the legacy and compact layouts before and after compression. It performs a full copy, a switch that rolls back, a second switch that commits inside the disposable cluster, index maintenance and final content and query comparisons. The tables are frozen throughout. Use the live checks below for writer behaviour.

Read `stages.log` for the timeline, `rollback.json` and `cutover.json` for the checked row counts, `comparison.json` for comparable sizes and latencies and `state.json` for the installed policies. If there are at least 5,001 ledger rows, none over 60 days old, and the archive is empty, the rehearsal also verifies initial archival and replay rejection in a transaction that rolls back. See `ledger.log` or the recorded reason for skipping that exercise.

The final test runs packet expiry in a transaction, records the effect in `retention.json`, rolls back and rechecks both baselines. Only the final verification line confirms completion. The disposable cluster is removed on exit, including on failure. The private results remain. The free-space preflight defaults to 25 GiB for this sample. Adjust `MIN_FREE_GB` for the actual uncompressed restore size, WAL, temporary files and headroom. Run the standalone load tests separately for useful throughput measurements.

## Upgrade and rehearsal

1. Record the existing container image IDs and selected database pair. Check free space on the data, WAL, temporary and archive filesystems. Budget for the original database, the shadow store, one large index build, recovery sets and WAL. Allow for the temporary cost of decompression in a trial. Freeze unrelated maintenance. Retain a known-good signed recovery point and prove the restore before touching the running pair.
2. Build the candidate once. Run its migration tool on the restored analytics database, then repeat it. The second run should say `no pending migrations`. For separate owner storage also apply `backend/src/db/owner-auth.sql` and `170_device_observers.sql` in one transaction there. The owner schema includes the setup name from migration 183. Reapply the named runtime grants and [verify both owner objects](runbook-migrate-ukmesh-1-to-2.md#rehearse-first-then-repeat-on-the-live-deployment). The managed stack does this through `db-migrate` and `scripts/full-dev/access.sh meshcore meshcore_owner_auth`. That access script is specific to the owned sample cluster. Do not point it at an arbitrary restore.
3. Bring all readers and writers up to the compatible backend before packing facts or deliveries. Confirm that the application works while the original table is authoritative. Use the existing target lease and replay controller during managed Dev maintenance. The manual tools require the owner connection in `MESHCORE_MIGRATE_DATABASE_URL` on loopback. In the following examples start in `backend/` with `npm run build` complete.
4. Inventory, copy and review checkpoints. The source stays live during the bulk copy. No mirroring trigger doubles ingest, ledger, outbox or rollup effects.

```bash
node dist/tools/storageAudit.js > "$work/before.json"
node dist/tools/packetStore.js plan
node dist/tools/packetStore.js backfill --approve=packet-store-backfill --max-windows=24
node dist/tools/packetStore.js plan
```

Each UTC hour commits independently at repeatable read. It is compared as a multiset of every column using PostgreSQL binary records, count equality and `EXCEPT ALL`. This includes duplicates and nulls and avoids precision loss in JavaScript. Repeat the bounded batch until caught up. There can be at most 4,096 windows per invocation. A count match is only a scheduling hint. The final comparison also catches same-count edits, moved rows, target-only hours and changes to privacy. A known changed hour can be rechecked and recopied.

```bash
node dist/tools/packetStore.js backfill --approve=packet-store-backfill \
  --recheck --from=2026-11-27T12:00:00Z --max-windows=1
node dist/tools/packetStore.js verify
node dist/tools/packetStore.js rehearse --approve=packet-store-rehearse
```

The rehearsal actually acquires the write fence, compares all windows, switches the relations and **rolls back**. Use a quiet restored copy. Unexpected ownership, unsupported grants, dependent objects, custom fixed schedules, shape changes or unrecognized triggers abort the transaction. No cascading table drop is used. A lock timeout leaves the source in charge. An optional `VACUUM (FULL, ANALYZE) packet_store.bodies` on the inactive shadow after a large copy can reclaim update bloat. It requires an exclusive lock and space for a rewrite.

5. Pause replay with `scripts/dev-all.sh replay suspend` from the repository root. Drain accepted writes, stop writers and background mutation jobs, then repeat the backfill and plan. Take a fresh recovery point including the final arrivals. Restrict readers during the relation swap. Use the verified recovery set identifier below. The ID is an audit label, so the operator must actually verify the backup.
6. Switch once, then verify references, permissions, role-specific writes, path uniqueness, reads, queue state and chunk policies. The post-switch verify command checks current references. The exact source comparison took place under lock inside cutover.

```bash
node dist/tools/packetStore.js cutover --approve=packet-store-cutover --backup-id="$backup_id"
node dist/tools/packetStore.js verify
node dist/tools/packetStore.js path-indexes --approve=packet-store-path-indexes
node dist/tools/packetStore.js path-residuals --approve=packet-store-path-residuals
```

The separate index step scans for duplicate UTC timestamp and UUID pairs, verifies the expected old index definitions, keeps the missing-identity fallback and replaces the wide overlap with the stable reception key plus BRIN. The command fails closed on unknown definitions. Repeat `path-residuals` until it reports zero pending. It rebuilds at most one registered compressed path chunk per transaction, only if the rowstore heap has zero bytes and its indexes consume at least 1 MiB. It locks and rechecks the chunk. Late rows, even on compressed chunks, exclude that heap from the operation. Retain the network/time, identity, endpoint and path-prefix indexes.

7. Restart the API and workers on the candidate, confirm their image IDs, then resume replay with `scripts/dev-all.sh replay resume`. Check `/api-readyz`, a public packets read, dashboard reads, two successive ingest checkpoints, privacy work, observation guards and error logs. Check the actual value of each job's `scheduled` flag. A new age alone does not turn on a frozen job.

   Run `python3 scripts/storage/dev-http.py` from the repository root before and after maintenance with active replay. It checks the main loopback API, recent full, slim and raw feeds, packet detail, statistics, path charts, multibyte paths and Spam Watch. It emits aggregate counts and elapsed milliseconds. The random recent packet and cache state make these smoke checks unsuitable for comparing latency across builds.

8. For frozen Dev only, a one-time compression pass handles already eligible chunks without enabling expiry. From the root use the command below once per target. On an isolated restore append the rehearsal container and restored database as the last two arguments. Re-run after a lock timeout to finish the remaining chunks.

```bash
for table in packets packet_paths node_status_samples node_neighbor_samples
do
  scripts/storage/compress-dev.sh "$table" "$snapshot" "--approve=compress-dev-$table" || break
done
```

9. Capture a post-switch pair. Restore it on a clean isolated cluster and repeat migration, reference checks and the API smoke test. Then run the [main Dev application drill](runbook-backup-restore.md#main-dev-application-drill). Check that the signed result names the deployed image, expected backup and verified datasets. Record the original job states before changing them.
10. For continuing compression, supply the verified restore receipt, signature, public key and independent fingerprint as described in [DB lifecycle](db-lifecycle.md). Resume each matching policy separately. Check each job ID, age, schedule and the result of its next run. Leave retention paused on a frozen historic sample. A thirty-day retention job would immediately expire older fixtures.

```bash
cd backend
export DATA_LIFECYCLE_COMPRESSION_ENABLED=true
export DATA_LIFECYCLE_COMPRESSION_TARGETS=packets,packet_paths,node_status_samples,node_neighbor_samples
for table in packets packet_paths node_status_samples node_neighbor_samples
do
  node dist/tools/dataLifecycle.js --resume-compression --target="$table" \
    --approve="resume-data-lifecycle-compression-$table" || break
done
```

## Recovery by stage

* Before the switch, the old table is authoritative. Fix the failed window and resume. To abandon a shadow deliberately, use `node dist/tools/packetStore.js discard --approve=packet-store-discard`. This preserves nodes referenced by path facts and refuses to run once active.
* During rehearsal or a failed swap, PostgreSQL rolls back both the relation change and its grants. Verify `mesh.packets` is still a table and `packet_store.cutover` is empty before resuming old writers.
* After commit, `mesh.packets` is a view and the old heap has been removed. Prefer a compatible backend fix. A previous image alone cannot restore the old schema. First pause intake, capture a separate current recovery point, preserve durable messages and identify the last committed ledger sequence. Restore the pre-switch pair on another cluster. Reconcile every post-snapshot write, including owner changes and replay identities, before repointing the stack. If that cannot be proved, keep the current database and repair forward. Do not replay side effects blindly. No automatic reverse conversion is provided.

## Operational history

Run these commands in `backend/` after updating the chart readers, sharing workers and their grants. Review each plan first. The CLI builds indexes concurrently outside a migration transaction. It allows 90 seconds for locks during each build because PostgreSQL may need older snapshots to finish. Other DDL uses a five-second lock timeout. If a concurrent build left an invalid index, check the table, columns, predicate, validity and uniqueness in `pg_index` and `pg_get_indexdef`. Remove only the confirmed failed build using `DROP INDEX CONCURRENTLY` and repeat the same command. Validate constraints before packing.

```bash
for target in facts deliveries charts links
do
  node dist/tools/compactHistory.js "$target" plan || break
done
node dist/tools/compactHistory.js links index --approve=index-links
node dist/tools/compactHistory.js facts pack --approve=pack-facts --max-batches=20
node dist/tools/compactHistory.js deliveries pack --approve=pack-deliveries --max-batches=20
node dist/tools/compactHistory.js charts pack --approve=pack-charts --max-batches=100
```

Facts and deliveries use at most 5,000 unlocked candidates per transaction. A short batch can mean some rows were locked. Recheck the plan. A chart batch refreshes one dirty closed UTC day. The initial chart setup enables transactional invalidation and obtains the affected dates once from the facts. It can scan substantial history. Run initial setup off peak. Schedule an individual job only where automatic work is intended.

```bash
node dist/tools/compactHistory.js charts schedule --approve=schedule-charts
node dist/tools/compactHistory.js charts pause --approve=pause-charts
```

The same pair of actions works for `facts` and `deliveries` with their corresponding approval strings. Scheduled jobs attempt one bounded pass per minute and skip conflicting storage maintenance. Pausing a schedule leaves existing packed rows readable. The invalidation triggers keep operating, so writes cannot leave a clean but obsolete chart.

| Workload | Space policy | Preserved behavior |
| --- | --- | --- |
| Observation ledger | Archive a bounded prefix after 60 days. Migration 173 changes the default five-minute cadence to one minute without enabling a stopped job. An idle pass avoids taking the ingest fence. | The append-only sequence and history view remain intact. UUID tombstones stay permanently unique, including for stale writers. |
| Decoded paths | Convert only supported one-dimensional arrays with a one-based lower bound. | An updated decode clears stale numeric keys. Path history remains available even after packet expiry. |
| Sharing | Share identical terminal payloads within a batch and the same owner, node, packet hash and source topic. | Pending, failed and delivering rows keep the payload. Requeue restores the exact body. A final release removes its reference-counted copy. |
| Link jobs | Index completion time with a small BRIN. Cleanup is bounded by physical row identity even on timestamp ties. | The existing primary key, generation evidence and 180-day retention window remain intact. No new destructive job is created. |
| Dashboards | Read precomputed daily network totals only for whole days with current privacy coverage. | Partial days, missing or invalidated summaries, observer and region scopes, test traffic, projections and stale privacy use their existing scoped queries. Only the exact path trend uses this policy. |

At 5,000 candidates per minute the ledger's best-case rate is 7.2 million rows per day. This is a scheduling ceiling. Monitor actual progress, job errors, dead tuples and retained age. Compression, archival and packing do not imply equivalent filesystem savings. Ordinary row updates may require vacuum and index maintenance before space can be reused. The UUID guards and indefinite path history continue to grow.

### Dev ledger controls

The two existing archive jobs can be managed together. The first moves receipts older than 60 days into the permanent archive. The second compresses closed chunks 14 days after their archive period ends. The history view retains the six ledger fields. Live socket event IDs belong to the hot journal. A deletion advances the socket floor so an expired cursor must reset. The UUID guard outlives both socket replay and packet content.

Use the local Dev restore receipt directory, separately provisioned public key and SHA-256 pin from the [application drill](runbook-backup-restore.md#main-dev-application-drill). Resuming checks a successful signed Dev drill less than seven days old for the installed backend image, the expected schema, both journal triggers and the configured schedules. The plan reports the eligible count in the first 5,000 rows. It makes no full-table scan. Pausing stops future runs without undoing an archive.

```bash
scripts/storage/dev-ledger.sh plan
scripts/storage/dev-ledger.sh resume --approve=resume-dev-ledger
# When maintenance requires a pause
scripts/storage/dev-ledger.sh pause --approve=pause-dev-ledger
```

Before the first archival, test the boundary on a frozen `storage_restore_*` copy that has at least 5,001 receipts, no eligible records and an empty archive. The first test ages 5,001 receipts, exercises two batches, compresses the result and attempts every replay. The second uses the real 30-day worker prune, runs bounded body cleanup and compares all protected packet, path and fact rows. Both tests run in transactions and roll back. Never change dates on the active database.

```bash
PGSERVICE=isolated_restore psql -XqAt -v ON_ERROR_STOP=1 -f scripts/storage/ledger-proof.sql
PGSERVICE=isolated_restore psql -XqAt -v ON_ERROR_STOP=1 -f scripts/storage/retention-proof.sql
```

## Reproduce the checks

Use a dedicated disposable TimescaleDB cluster, a separate bounded `noeviction` Redis instance, and the same backend build for both sides. `TEST_INGEST_DATABASE_URL` must allow creation of disposable databases. Keep the application and real data out of the test runner. The storage benchmark creates two temporary databases. Its WAL measurement is cluster-wide, so run it without other writers on that cluster.

```bash
npm run test:storage-integration
TEST_STORAGE_OBSERVATIONS=62000 npm run benchmark:storage > "$work/benchmark.log"
node dist/tools/storageAudit.js --at=2026-11-27T23:13:57.546Z > "$work/profile.json"
node dist/tools/storageAudit.js --at=2026-11-27T23:13:57.546Z --queries-only > "$work/queries.json"
```

Use a populated time anchor and preserve it across runs. The audit emits counts, hashes, relation sizes, index use since the last statistics reset, job state and three elapsed times per probe. A changing query result aborts a run. The five-minute packet query reuses the API repository at a historical clock. The learning queries reuse the actual SQL builders. The numeric worker endpoint must match the logical view. Daily totals are compared with the raw scoped seven-day trend. An empty or unrefreshed day uses raw facts and contributes no acceleration.

Use a private loopback URL in `TEST_STORAGE_REPLAY_DATABASE_URL` to a separate `storage_restore_*` database with the compact layout and **all** scheduled jobs paused. Before adding any test traffic, run the read-only API test against a recent snapshot. It needs two visible receivers in the past 24 hours. Under `meshcore_api` it exercises the actual RF queries, 24-hour and 28-day receiver history, a missing receiver and the maximum GeoJSON export. Each query has a 4.5-second timeout. It reports aggregate counts and execution times without recording plans or node IDs.

```bash
TEST_STORAGE_REPLAY_CONFIRM=storage_restore_after \
  node --import tsx --test src/db/storageReads.integration.test.ts
```

For the real reception replay, finish all baseline and restore comparisons first. This test commits new observation IDs and timestamps into the disposable database. It reads an existing 24-hour sample and passes the stored reception fields to the normal transaction as `meshcore_ingest`. It checks a duplicate retry, guards, ledger, paths, facts and exact reception values. It does not publish to MQTT.

```bash
TEST_STORAGE_REPLAY_CONFIRM=storage_restore_after \
  TEST_STORAGE_REPLAY_AT=2026-11-27T23:13:57.546Z TEST_STORAGE_OBSERVATIONS=62000 \
  node --import tsx --test src/db/storageReplay.integration.test.ts
```

From the repository root, use a fresh psql session for each proof. Compare the exact outputs across migration and compression. Run the content proof on both sides of the **same** column layout, including any additive field migrations. For histories with continuing arrivals, set the same exclusive `-v before=UTC_TIMESTAMP` on both reads and account for the later arrivals separately. An actual late arrival in the earlier interval is a real difference and must be reconciled. The path trial deliberately decompresses and rebuilds indexes on a disposable copy. Although the transaction rolls back, WAL and dead index pages may remain. Do not use it on the running sample.

```bash
# Use local libpq service profiles and a protected passfile.
PGSERVICE=dev_migration psql -XqAt -v ON_ERROR_STOP=1 -f scripts/storage/content-proof.sql
PGSERVICE=dev_migration psql -XqAt -v ON_ERROR_STOP=1 -f scripts/storage/fact-proof.sql
PGSERVICE=isolated_restore psql -XqAt -v ON_ERROR_STOP=1 -v isolated=1 \
  -v as_of=2026-11-27T23:13:57.546Z -f scripts/storage/path-index-trial.sql
PGSERVICE=isolated_restore psql -XqAt -v ON_ERROR_STOP=1 \
  -v as_of=2026-11-27T23:13:57.546Z -f scripts/storage/hash-proof.sql
```

To compare compression ages independently of the packet split, start with an uncompressed, migrated `storage_restore_*` copy. Choose a horizon inside the captured history. The first pass compresses only the older chunks. The second adds newly eligible chunks without changing job settings. Both passes commit changes to this disposable database. A later horizon can be used to measure the present-day layout.

```bash
for profile in legacy earlier
do
  PGSERVICE=isolated_restore psql -XqAt -v ON_ERROR_STOP=1 -v isolated=1 \
    -v as_of=2026-12-14T00:00Z -v profile="$profile" -f scripts/storage/compression-trial.sql || break
done
```

Capture four JSON audits at the same query anchor on an unchanged population. Use the migrated table, the compressed migrated table, the switched store before compression and the final compressed store, in that order. The comparison checks query digests, counts, expected layouts, engine versions and the time window. It does not replace the full row comparisons above.

```bash
python3 scripts/storage/compare-audits.py "$work/legacy.json" "$work/compressed.json" \
  "$work/split.json" "$work/final.json" > "$work/comparison.json"
```

### Refreshing the capacity estimate

From the repository root, use a compact database audit with current planner statistics and a successful paired benchmark on an otherwise idle cluster. Use the number of recorded **receptions** per day. For example, 438,265 in 23 hours scales to 457,320 in 24 hours.

```bash
python3 -B scripts/storage/capacity.py "$work/profile.json" "$work/benchmark.log" \
  --daily 457320 --multiples 1 2 5 10 > "$work/capacity.json"
```

The [calculator](../scripts/storage/capacity.py) checks both runs for identical reception counts, contents and guard coverage. It uses observed packet bytes per reception from that input, plus ledger and permanent guard relation sizes divided by their estimated row counts in the audit. It projects whole-day windows in decimal GB. Recheck the ratios when the mix of frames, observers or payload versions changes. If estimates are missing or stale, refresh statistics before measuring.

Budget separately for compression delay, the remaining partial chunk, closed chunks, paths, facts, telemetry, deliveries, maintenance and backups. WAL generated per day describes write volume. Use actual retention and replication lag to size WAL storage. Compare the required ledger moves per minute with **measured** sustained archival throughput. The 5,000-row scheduling ceiling assumes each scheduled batch fills and completes on time. The [Dev results](performance/storage-20270102.md#same-input-write-cost-and-capacity) include the 1× through 10× scenarios.

### Observer traffic through the broker

From the repository root, with the Dev pair running and `DEV_STORAGE_KEYS` provisioned, select a signed **post-switch** database snapshot. Run this separately from a production or Dev benchmark so the Docker host has room for a fresh PostgreSQL data volume, WAL, the restore and the new arrivals. The minimum free-space preflight defaults to 10 GiB. Check the Docker volume filesystem independently when its data directory is inaccessible.

```bash
TEST_STORAGE_OBSERVATIONS=62000 TEST_STORAGE_RATE=62 TEST_STORAGE_MIXED=1 \
  scripts/storage/check-observers.sh "$post_switch_snapshot" --approve=isolated-observer-replay
```

This test takes the image IDs of the installed Dev database, Redis, broker, ingest and link services. It creates an internal Docker network with no published ports, restores both databases into a fresh cluster, verifies the snapshot and checks that the compact layout is active with background jobs paused. All login credentials are temporary. The generator runs in the isolated broker's network namespace and publishes to loopback. No packets go to the active Dev broker.

The sender uses QoS 1 and includes one extra copy every thousand receptions. Each default group of 62 has five wire identities across 58 receivers. The one- and two-byte routes, frame bytes, receiver, topic, RSSI, SNR, hop count and path values are checked as a multiset against the ingress output. The test also checks unique observations, UIDs, tombstones, packet counts, paths and facts against new ledger rows. Every reception must resolve to the expected body and each two-byte route must produce its own matching link commit. The time includes the interval from first publish to observing the ledger and link commits. It excludes setup and verification. The command fails on a mismatch, unhealthy intake or link worker, abnormal intake shutdown or an effective rate below 4,382,650 receptions in 23 hours.

Three observations in every group use one receiver, path and frame. The second changes just the timestamp and the third changes only the signal readings. All three must appear. This distinguishes real successive receptions from retries even when there is no change in the transmitter or route.

With `TEST_STORAGE_MIXED=1` the generator also sends one timed status per reception and an extra retry every thousand statuses. The proof checks the full sample count and a separate digest of the readings. Only receptions contribute to the rate. Omit the flag for a packet-only run.

For concurrent historical reads also export `TEST_STORAGE_AUDIT_AT` with a populated UTC anchor in the restored history. The audit runs the same installed read-only API, ML, privacy and chart SQL in its own container. Its three runs per probe must agree, including the raw and daily path trends and the two privacy lookups. All eight probes must return data and complete entirely inside the publication interval. A short sample may be too brief for this check. Omit the variable for a write-only comparison.

When the migration rehearsal and broker snapshot contain the same historical window, also set `TEST_STORAGE_AUDIT_REFERENCE` to the rehearsal's `comparison.json`. This requires the exact window, result counts and digests to match across both tests. Look for `referenceChecked: true` in the concurrent read report. A later snapshot with corrections to the historical window needs its own baseline.

Set `TEST_STORAGE_OBSERVER_SCALE=10` to simulate 580 receivers and 124 receptions per UID. Choose a multiple of 620 for this case, or 62 by default, up to 620,000. The rate parameter is a requested publication rate in receptions per second, up to 500. To hold the count of distinct transmissions at 1,800 while increasing receptions tenfold, use the following pair. Both start from a new restore. At 62/s the publication phases take six minutes and one hour respectively.

```bash
export TEST_STORAGE_AUDIT_AT=2026-11-27T23:13:57.546Z
export TEST_STORAGE_AUDIT_REFERENCE="$new_results_directory/comparison.json"
for scale in 1 10
do
  TEST_STORAGE_OBSERVER_SCALE="$scale" TEST_STORAGE_OBSERVATIONS="$((22320 * scale))" \
    TEST_STORAGE_RATE=62 TEST_STORAGE_MIXED=1 scripts/storage/check-observers.sh \
    "$post_switch_snapshot" --approve=isolated-observer-replay || break
done
```

Each run generates new identities. The sender uses one exact payload per UID to isolate the effect of adding receivers. The paired database writer benchmark also exercises differing payload versions for the same UID. `packetGrowthBytes` measures the change in allocated bytes across packet chunks and indexes, bodies, nodes, topics and hash aliases. Page reuse and allocation granularity affect small runs. Size the status, path, fact and ledger tables separately.

The sender stops before verification. The test counts the physical rows, ledger matches, non-null body references, resolved references and matching UID, network, type, identity version and last-observed bounds. Each count must match the published reception count. The full-store verifier then rechecks the restored rows and the new arrivals together. Only the interval through queue drain enters the reported throughput.

The broker test covers durable intake, storage and link job processing. Synthetic receivers have no configured locations. A job commit proves processing and deduplication, without requiring a physical radio link to be inferred. No owner destination, external integration or public clients are provisioned on its private network. All scheduled jobs stay off by default.

### Archiving while new receipts arrive

For a separate 10 to 60 minute run on a snapshot with no existing archive and no 60-day-old ledger entries, add `TEST_STORAGE_ARCHIVE=1`. This creates a backlog in the isolated restore and enables only its existing one-minute archive job. For example, keep the same audit settings and run from the repository root.

```bash
TEST_STORAGE_ARCHIVE=1 TEST_STORAGE_OBSERVER_SCALE=10 TEST_STORAGE_OBSERVATIONS=62000 \
  TEST_STORAGE_RATE=62 TEST_STORAGE_MIXED=1 scripts/storage/check-observers.sh \
  "$post_switch_snapshot" --approve=isolated-observer-replay
```

The [archive fixture](../scripts/storage/observer-archive.sql) ages a bounded prefix of ledger records to 61 days, keeping the arrival times and IDs. It saves the expected history before starting the job. It measures from arming the scheduler, including the initial minute before the first run, through intake shutdown. It then pauses the job and checks the full aged history, tombstones, socket retention floor and actual committed archive count. The test requires zero job failures and an average of at least 4,382,650 rows per 23 hours while also passing the normal ingest checks. The disposable cluster and its fixture are removed together.

### Live read and reconnect checks

With active Dev replay on the original loopback API, run both commands from the repository root. The socket check uses the installed backend dependencies. It records only aggregate results.

```bash
python3 scripts/storage/dev-http.py
node scripts/storage/dev-socket.mjs
PGSERVICE=dev_migration psql -XqAt -v ON_ERROR_STOP=1 -f scripts/storage/dev-state.sql
```

The socket test receives an initial snapshot and 16 ordered live events. It reconnects twice using the fourth event's cursor. It checks that the remaining 12 events arrive exactly once and in order in both legacy and column-oriented formats. Test a quiet restore with the historical probes instead.

The read-only state query is for the **post-switch** layout after path index maintenance. It also works on a quiet restored pair. It checks the physical and logical relations, named service privileges, path indexes and retention settings. Review the reported migration and cutover, invalid index count, chunk coverage, job ages, schedules and failures. A restored pair must have jobs paused. On the working sample, compare against the intended policy state and allow at least one scheduled pass for newly eligible chunks.

Save the result of `SELECT max(seq) FROM mesh.ingest_observation_ledger` while input is stopped. A few minutes after resuming the durable Dev replay, use that sequence as the lower bound for a read-only check.

```bash
PGSERVICE=dev_migration psql -XqAt -v ON_ERROR_STOP=1 -v after_seq="$stopped_seq" \
  -f scripts/storage/dev-receptions.sql
```

The check excludes the latest 30 seconds, counts the actual rows after the cursor and joins the receipts to packets and permanent replay guards. Check that ledger, guard, distinct observation and packet counts agree and that socket IDs are present. For public, visible two- and three-byte flood routes it derives the same live job IDs as the link publisher. Compare `eligibleLinks` with `matchedLinks` after the queue drains. Several receptions can share a link key. `previousLinks` counts matches completed before the first reception time in the range. This is common when Dev replays existing traffic. Investigate unresolved differences, nonempty privacy work and failed jobs separately.

The ledger cannot reveal messages that never reached the writer. For a closed Dev replay interval, also compare the source archive directly. Use the managed migration connection in `MESHCORE_MIGRATE_DATABASE_URL` on loopback port 5433, database `meshcore`, and the local replay archive for that cycle. Read the player cursor before resuming and again after stopping the publisher and draining the broker. Choose an inclusive UTC start just before resuming and an exclusive UTC end after drain.

```bash
node scripts/storage/dev-replay-window.mjs "$after_cursor" "$through_cursor" "$from_utc" "$until_utc" exact
```

The cursors exclude the starting event and include the last one. The check supports one cycle, up to 100,000 events and two hours. It compares multiplicity, receiver, frame, signal and topic for packets, and the status readings for telemetry. The local replay assigns new observation times. Use `coverage` to investigate a wider time window that includes unrelated rows. It still fails on a missing event and reports additional rows. Require `exact` for a clean closed interval.
