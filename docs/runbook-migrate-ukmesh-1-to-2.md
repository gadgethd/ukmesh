# Upgrade a running UKMesh site from main to ukmesh-dev

Start with the [promotion checklist](live-upgrade-handoff.md) before merging.
Follow this walkthrough on the production host during an approved release
window. Use the isolated DEV stack for rehearsal and the operator workstation
for recovery evidence. Keep the exact production credentials, observer records,
private endpoints and receipts in protected operator storage.

## Current main to ukmesh-dev

Use this route for an existing site on GitHub `main`. The source identifies
as 2.0.0 and the UKMesh 2.5 candidate as 2.5.0. On 2 January 2027 the source was
`cd14ced1857609303ceee5b81c8d824f2592684f`. Its 172 SQL migration files
through `171_packet_frame_fields.sql` are unchanged in this candidate.
The [Dev evidence](performance/storage-20270102.md) includes a restored
older Dev database. It does not establish the state of your live database.

### Confirm the starting point

Before promotion, in a maintenance checkout, fetch both branches without switching the running
checkout. Run each block in Bash and stop on error. Compare the running
backend's image revision with the source below. If it differs, compare the
actual deployed revision too. If either branch has advanced, review the
additional changes before using this sequence.

```bash
set -euo pipefail
git fetch --no-tags origin \
  refs/heads/main:refs/remotes/origin/main \
  refs/heads/ukmesh-dev:refs/remotes/origin/ukmesh-dev
base=$(git rev-parse origin/main)
candidate=$(git rev-parse origin/ukmesh-dev)
printf 'Source %s\nCandidate %s\n' "$base" "$candidate"
git merge-base --is-ancestor "$base" "$candidate"
git diff --name-status "$base" "$candidate" -- 'backend/src/db/migrations/*.sql'
git diff "$base" "$candidate" -- .env.example docker-compose.yml docker-compose.live.yml
```

Save both SHAs with the release record. If the ancestry check fails, incorporate
the newer main commits on DEV and repeat the checks. After promotion compare
the saved base and the actual running revision with the final release SHA.
Comparing the two moving branches after merging can hide the entire upgrade.

Expect **13 additions** for the stated base. The runner uses full filenames. It must apply
`170_device_observers.sql` even when `170_private_repeater_display.sql`
and 171 are recorded. Then 172–177 install compression, ledger and packet
storage support, 178–180 add compact facts, deliveries and daily analytics,
and 181–182 add packet lookups. Migration 183 adds the owner’s saved setup
name. Never renumber a file or seed a ledger row.

Record the following on the source and restored analytics database using a
protected libpq service entry. Compare the complete ordered output. Stop on
unexplained differences or checksum errors. Before the switch, expect
`mesh.packets` to have kind `r`. If it is already a view, inspect the
[recovery state](storage-migration.md#recovery-by-stage) before continuing.

```bash
PGSERVICE="${ANALYTICS_SERVICE:?Select the analytics database}" psql -X -v ON_ERROR_STOP=1 <<'SQL'
SELECT current_database(), current_user, extversion FROM pg_extension WHERE extname='timescaledb';
SELECT name, checksum_sha256 FROM public.schema_migrations ORDER BY name;
SELECT relkind FROM pg_class WHERE oid='mesh.packets'::regclass;
SELECT job_id, proc_name, scheduled, config FROM timescaledb_information.jobs ORDER BY job_id;
SQL
```

### Rehearse first, then repeat on the live deployment

1. Follow sections 1–2 below. Pin the candidate revision, build rehearsal images
   and restore the site's signed backup to isolated stores. Use a separate
   broker and block outbound delivery during rehearsal. Budget space for both
   packet stores, WAL, index builds and recovery. Measure the pause on that
   restore. Dev needed about 30 minutes for the main switch. If the broker
   cannot buffer the measured outage, pause publishers upstream first.
2. For live, complete section 3 and rehearse the signed images first.
   Before section 4, drain the current MQTT session and pause all writers,
   including privacy workers and scheduled mutations. Preserve the client ID
   and session. Take a verified recovery point. Run from the approved candidate
   checkout with the **live project's** Compose overlays for that environment.
   Keep device enrollment disabled during the upgrade. Check the actual proxy
   addresses against `TRUSTED_PROXY_PEERS` before exposing the candidate.
3. Apply the analytics schema twice. The second run must report
   `no pending migrations`. The explicit job leaves the original packet
   table authoritative. Section 4 may safely repeat the migration check.

   ```bash
   : "${CANDIDATE_BACKEND_IMAGE:?Set the verified backend digest}"
   for pass in 1 2; do
     BACKEND_IMAGE="$CANDIDATE_BACKEND_IMAGE" docker compose run --rm --no-deps -T db-migrate
   done
   ```

4. **Separate owner database only** — use its schema owner and confirm the
   selected database before applying both files in a single transaction.
   Consolidated owners use the analytics migration instead.

   ```bash
   export PGSERVICE="${OWNER_SERVICE:?Select the separate owner database}"
   psql -X -v ON_ERROR_STOP=1 -c 'SELECT current_database(), current_user'
   psql -X -v ON_ERROR_STOP=1 --single-transaction \
     -f backend/src/db/owner-auth.sql -f backend/src/db/migrations/170_device_observers.sql
   unset PGSERVICE
   ```

   The owner schema already includes the column added by
   `183_owner_setup_name.sql`. Run these checks on the owner database
   (analytics for a consolidated deployment) as the owner runtime role.
   Both statements must succeed even when there are no rows.

   ```sql
   SELECT setup_name FROM core.owner_account_nodes LIMIT 0;
   SELECT 1 FROM core.device_receipts LIMIT 0;
   ```

   Reconcile [analytics grants](upgrade-2.0.md#owner-authorization-and-configuration)
   and the owner runtime role's read/write privileges on the new device tables
   against the [owner policy](../scripts/lib/restore-owner-grants.sql).
   That file targets disposable restores. Adapt grants to the actual roles
   and session schema. Verify existing owner access and revocation.
5. Follow the applicable section 4 handoff and section 5 checks on the original
   packet table. Use the split route if `mqtt-ingest` already owns MQTT.
   Confirm every writer uses the candidate before resuming traffic. Never
   use the DEV launcher, fixture grants or replay commands on the live site.
6. Complete the storage switch below in a second maintenance window. The
   bulk copy can run while the upgraded site serves traffic.

### Switch packet storage

Use the pinned backend build in a protected maintenance shell with Node 26.
From the candidate root run `cd backend && npm ci && npm run build`. Supply
`MESHCORE_MIGRATE_DATABASE_URL` through the protected environment with the
database owner and an explicit analytics database on loopback. Use a private
tunnel if necessary. Confirm its destination before writing. A Compose
hostname will fail the tool's loopback check.

```bash
: "${MESHCORE_MIGRATE_DATABASE_URL:?Set the protected owner connection}"
node dist/tools/packetStore.js plan
node dist/tools/packetStore.js backfill --approve=packet-store-backfill --max-windows=24
node dist/tools/packetStore.js plan
```

Repeat the bounded backfill until caught up. On the quiet **restore only**,
run `node dist/tools/packetStore.js rehearse --approve=packet-store-rehearse`
to test rollback, then test the committed switch below on that restore.
Use the [window repair procedure](storage-migration.md#upgrade-and-rehearsal)
if any comparison fails.

On each target, drain MQTT again, stop writers and mutation jobs, restrict
readers, repeat backfill until current and capture a fresh verified recovery
point covering the final writes. Set `backup_id` to that set's identifier.
The CLI records this label without verifying the backup itself.

```bash
node dist/tools/packetStore.js verify
node dist/tools/packetStore.js cutover --approve=packet-store-cutover --backup-id="${backup_id:?Verified recovery set required}"
node dist/tools/packetStore.js verify
```

Expect one row in `packet_store.cutover` and kind `v` for `mesh.packets`.
Restart only the candidate services, resume one ingest consumer and repeat
section 5. Compare queue depth, dropped messages, receipt counts, paths and
privacy against the recorded checkpoints. Verify a fresh restore of the
switched pair before changing maintenance schedules. Follow the
[path index steps](storage-migration.md#upgrade-and-rehearsal),
[operational history steps](storage-migration.md#operational-history) and
[lifecycle controls](db-lifecycle.md) separately. Check actual compression
ages of 3/7/3/1 days for packets, paths, status and neighbours respectively.
Keep 30 days of packet content and indefinite paths. Keep local backups
until a separate destination passes a restore.

**Rollback boundary** — before commit the old packet table remains authoritative.
After commit its heap is gone. Keep writers stopped on a failed check, inspect
the relation kind and cutover record, then repair forward or restore the verified
pre-switch stores and reconcile subsequent arrivals. Restarting the old image
alone cannot undo the switch. See section 6.

## 1. Record the running deployment

- Record the current full Git revision, Compose project, checkout path, file
  overlays, enabled profiles, external infrastructure project and immutable
  image digests. Include CoreScope, Beacon server, Beacon web and Health Check
  wherever they are deployed. Collect the previous CoreScope asset revision.
- Decide which upgrade path applies by inspecting the **running** runtime. A
  combined backend owns HTTP and MQTT. A split deployment has `backend` serving
  HTTP and `mqtt-ingest` owning the broker session. The checked-out Compose file
  alone cannot identify the running layout.
- Record the schema ledger, analytics and owner database layouts, role grants,
  MQTT endpoint and persistent client configuration, and the currently enabled
  feature flags. Keep the broker password and ACL files, owner cookie signing
  key, and active owner grant inventory.
- Record the current tunnel or reverse-proxy routes and their upstreams,
  including the site, map app, MQTT, CoreScope, Beacon, Health Check and existing
  flasher. Record the active HopReach configuration override, RF data volume and
  the expected GPU broker. Keep copies of the prior configuration and hashed
  frontend assets for rollback.

Use the actual project name and overlays from the inventory for every command on
the host. In the standard live layout, run these commands from the existing
application checkout. If it uses additional Compose files, append them in the
reviewed order. Keep the existing protected environment and profiles active.

```bash
: "${COMPOSE_PROJECT_NAME:?Set the existing live Compose project}"
export COMPOSE_PROJECT_NAME
export COMPOSE_FILE=docker-compose.yml:docker-compose.live.yml
docker compose config --quiet
docker compose ps
```

[Live Compose layout](operations.md#live-host-compose-overlay)

## 2. Rehearse and approve the release

1. Pin one candidate revision. Record CI, companion source tests, the 1× and
   10× production-profile results and the desktop/mobile browser checks. Recheck
   affected gates if code, image inputs, feature flags or routing change.
2. On an isolated copy of the recorded deployment, rehearse the migration,
   explicit backfills, privacy convergence, owner access, both socket formats
   and the broker handoff if needed. Run the previous image set against the
   migrated copy with only one set of writers. Separately verify recovery from
   a signed pre-upgrade backup. Record which rollback path is viable.
3. Rehearse a browser tab left open across the switch. Compare the actual
   previous worker and hashed assets with the candidate. Retain the old assets
   for at least seven days or the longer agreed rollback window.

[Candidate verification](production-verification.md) ·
[Technical upgrade requirements](upgrade-2.0.md) ·
[Backup and restore procedure](runbook-backup-restore.md)

## 3. Select signed images and review configuration

After approval, tag the reviewed production revision and publish the release.
If branch promotion changes the release revision, verify the final revision
and rerun the affected gates before tagging. The
`Signed container release` workflow scans and publishes evidence for
all 13 components in the [release matrix](../.github/workflows/release.yml). The signing job runs for a version tag through the
`release-signing` environment. Verify each deployed digest, source revision
and required companion source label before use. Use the same signed backend
digest for the API, MQTT ingest and migration job.

The following example checks the candidate backend with the operator's
configured keyless trust policy. Run the corresponding verification for the
other deployed images. Use the key-pair procedure if that is the enrolled
release policy. During the release window, place the reviewed 2.5 checkout at
the existing application path and select the reviewed live overlays. Run the
adoption check from that checkout before replacing a container.

```bash
: "${SOURCE_REVISION:?Set the approved full release commit}"
: "${CANDIDATE_BACKEND_IMAGE:?Set the signed backend repository digest}"
test "$(git rev-parse HEAD)" = "$SOURCE_REVISION"
test -z "$(git status --porcelain --untracked-files=no)"
cosign verify "$CANDIDATE_BACKEND_IMAGE" \
  --certificate-identity-regexp "${COSIGN_CERTIFICATE_IDENTITY_REGEXP:?}" \
  --certificate-oidc-issuer "${COSIGN_CERTIFICATE_OIDC_ISSUER:?}"
docker pull "$CANDIDATE_BACKEND_IMAGE"
test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' \
  "$CANDIDATE_BACKEND_IMAGE")" = "$SOURCE_REVISION"
docker compose config --quiet
bash scripts/check-compose-adoption.sh backend
```

| Area | What to carry into 2.5 |
| --- | --- |
| Database | Use the same external infrastructure, volumes and reviewed role settings. Keep the separate owner database and session schema if the installation uses them. Bootstrap missing roles before running grant migrations. |
| MQTT | Keep the production endpoint, login, `MQTT_CLIENT_ID`, session store and reviewed ingest mode. Check the password directory bind before starting the dedicated service. Keep `MQTT_SELF_ENROLLMENT=false` for the initial upgrade if the physical pilot is pending. |
| CoreScope and Beacon | Keep the existing public origins until the candidate origins pass HTTP, socket and visibility checks. Use the signed companion digests, restricted readers and matching CoreScope asset revision. |
| Health Check and flasher | Preserve the standalone hostnames. Verify the mounted Health Check app and its same-origin WebSocket on the website. The public flasher keeps its existing hostname. |
| HopReach | Keep the RF volume and any existing `HOPREACH_CONFIG_PATH`. The default runs locally on the CPU. Check the next scheduled job. To ship the new `/hopreach` website workspace, set the production build flag before creating the website image and configure the public RF projection. |
| Browser and edge | Keep the original public hostname and path mappings and the prior hashed assets. Prepare targeted revalidation for mutable HTML, worker scripts and any APIs the old edge cached. |

[Immutable release preflight](runbook-release-rollback.md#preconditions) ·
[Compose adoption](runbook-release-rollback.md#compose-adoption-preflight) ·
[Companion origins](../deploy/companions/README.md) ·
[HopReach workspace](hopreach-workspace.md) ·
[RF rollout](rf-coverage-rollout.md)

## 4. Migrate and replace the runtime

Enter the rehearsed maintenance state. Record the UTC start, the last committed
packet checkpoint, broker drop and queue counters, and current privacy
generation. Keep the existing broker and its persistent session available.
Complete the signed-image and restore-receipt preconditions for the release.
Use the same reviewed Compose settings for the commands and release scripts.
When CoreScope and Beacon are part of the existing deployment, set
`BACKUP_REQUIRE_COMPANIONS=true` in the release shell so the replacement
preflight checks their recovery evidence.

### Existing split deployment

Use the controlled replacement for an adopted split installation. The script
verifies release evidence, applies migrations, prepares and reads back public
chart snapshots before replacing the API, and checks prior-image
compatibility and service readiness. Resolve a failed step before replacing
another service.

```bash
bash scripts/replace-container.sh backend \
  --image="$CANDIDATE_BACKEND_IMAGE" --backend-image="$CANDIDATE_BACKEND_IMAGE" \
  --source-revision="$SOURCE_REVISION"
bash scripts/replace-container.sh mqtt-ingest \
  --image="$CANDIDATE_BACKEND_IMAGE" --backend-image="$CANDIDATE_BACKEND_IMAGE" \
  --source-revision="$SOURCE_REVISION"
```

[Release one service](runbook-release-rollback.md#release-one-service)

### First split from a combined backend

Use the following handoff only after rehearsal with the actual prior runtime,
data and owner configuration. The single-service replacement script stops
when the runtime layouts differ. Verify signatures, builds, recovery
evidence and Compose adoption before using these explicit commands.
Run each block in Bash and stop at any failed command.

```bash
set -euo pipefail
BACKEND_IMAGE="$CANDIDATE_BACKEND_IMAGE" docker compose run --rm --no-deps -T db-migrate
BACKEND_IMAGE="$CANDIDATE_BACKEND_IMAGE" docker compose run --rm --no-deps -T \
  backend node dist/tools/prepareChartSnapshots.js
```

Check the migration ledger, grants, privacy convergence and chart preparation.
After those checks pass, replace the combined backend with the API service.
Confirm the old container has exited before starting the dedicated MQTT
consumer. The API readiness endpoint checks the API during the handoff.
Aggregate readiness includes ingest and follows after it starts.

```bash
set -euo pipefail
prior_backend_id=$(docker compose ps --status running -q backend)
test -n "$prior_backend_id"
prior_ingest_id=$(docker compose ps --status running -q mqtt-ingest)
test -z "$prior_ingest_id"
BACKEND_IMAGE="$CANDIDATE_BACKEND_IMAGE" docker compose up -d \
  --no-build --no-deps --wait --wait-timeout 240 backend
curl -fsS http://127.0.0.1:3000/api-readyz | jq -e '.status == "ready"' >/dev/null
candidate_backend_id=$(docker compose ps --status running -q backend)
test -n "$candidate_backend_id"
test "$candidate_backend_id" != "$prior_backend_id"
running_containers=$(docker ps --no-trunc --format '{{.ID}}')
if grep -Fxq -- "$prior_backend_id" <<< "$running_containers"; then
  printf '%s\n' 'Stop the handoff. The previous backend is still running.' >&2
  exit 1
fi
BACKEND_IMAGE="$CANDIDATE_BACKEND_IMAGE" docker compose up -d \
  --no-build --no-deps --wait --wait-timeout 240 mqtt-ingest
```

Confirm broker session resumption and one owner per configured client ID.
Wait for queue drain and verify commits and acknowledgements advance without
increasing the drop counter. Offline delivery depends on retained sessions,
eligible QoS 1 messages and available queue space.

[MQTT handoff and restart](operations.md#restart-mqtt-ingest-or-the-api-independently) ·
[Privacy convergence](privacy-convergence.md)

### Workers, companion origins and public edge

Use the signed replacement procedure for adopted services. Start new
candidate services with the reviewed pinned Compose configuration. Keep the
privacy and region snapshot workers on the candidate backend digest. Follow
the rehearsed order for the remaining workers, frontend origins and optional
companion overlay. Persist deployed digests in the managed settings.

Check the candidate companion origins before switching their upstreams.
With the documented overlay, check the CoreScope origin on loopback port
`3191` and the Beacon feed and `/beacon/readyz` on port `3192`. Check
the existing Health Check origin. Apply targeted cache revalidation and
preserve the previous hashed assets.

[Companion origin deployment](../deploy/companions/README.md) ·
[Browser cutover and rollback](upgrade-2.0.md#browser-and-lifecycle-rollback-limits)

## 5. Verify before opening traffic

```bash
docker compose ps
curl -fsS http://127.0.0.1:3000/readyz | jq -e '.status == "ready"' >/dev/null
docker compose exec -T mqtt-ingest wget -qO- http://127.0.0.1:3000/readyz \
  | jq -e '.status == "ready"' >/dev/null
curl -fsS http://127.0.0.1:9092/-/ready >/dev/null
```

| Check | Evidence to record |
| --- | --- |
| MQTT and public sockets | A known existing observer can reconnect. The broker resumes the ingest session and drains its queue. Both `legacy` and `columns-v1` receive an initial state and resume from a retained cursor. Keep the 72,000-packet delivery proof with the controlled DEV run. |
| Public website and app | Open the original URLs on desktop and mobile. Check map, chats, packets, repeater search, regions, charts, Health Check, login and flasher. Exercise the actual companion upstreams and an old tab across the cache change. |
| HopReach | On the release host, confirm the configured broker's private `GET /gpu/status` returns `worker_connected=true`. Confirm the coordinator reports `remote_gpu` during the scheduled refresh. Check the existing `/rf-coverage/` metadata, progress and Standard and Precision tiles. Check the new website projection if enabled. |
| Privacy and owners | Verify the correct network scope, privacy convergence and certified region publication. Check owner login, revoke a rehearsal session and verify the owner grants and protected operator routes. |
| Operations | Confirm monitoring and a controlled alert, expected background work, and disk, swap, queue and database health throughout the observation window. Record failures and hold traffic until resolved. |

Check broker metrics from the live infrastructure project. The exporter needs
authenticated MQTT at `tcp://mosquitto:1883` on the shared Docker network.
Keep that port unpublished on the host and confirm Prometheus receives fresh broker
metrics. Check WebSocket ingest on port `9001` separately.

Keep an observation window after reopening traffic. Roll back for an exposed
private record, wrong network scope, competing broker consumers, packet loss,
failed readiness or a broken public origin.

## 6. Roll back if needed

Hold affected ingress. Use the previous signed images and matching
configuration only if they passed the compatibility rehearsal on the migrated
schema and the data remains sound. Stop candidate-only writers. When returning
to a combined runtime, stop `mqtt-ingest` and verify it has exited before
starting the previous backend. Restore prior companion origins and frontend
assets. Check broker ownership, privacy, owner access and readiness before
reopening traffic.

If the prior images cannot use the migrated schema, or data needs recovery,
stop ingest and the writers and use the verified backup recovery procedure.
Track the selected recovery point and any packets to replay. Leave the
migration ledger intact and retain the failed stores for review.

[Release rollback](runbook-release-rollback.md#stop-and-rollback-conditions) ·
[Backup and restore](runbook-backup-restore.md)

## 7. Pilot MQTT self-service separately

This section covers password provisioning. For UKMesh 2.5 follow
[automatic signed signup](device-observers/production.md#automatic-signup-at-the-ukmesh-25-upgrade)
after the core migration. Leave the password pilot off for this deployment.

Use an owned MCRS repeater and Linux bridge to qualify the production
enrollment path before enabling it. Verify the user can choose a plain
username, a duplicate is rejected, and the generated 24-character password
works. Confirm existing observers remain connected while creating
credentials and the new observer's first packet reaches the database. After
the plugin and reloader are installed, routine credential changes use a live
reload.

[MQTT onboarding and pilot](mqtt-onboarding.md)
