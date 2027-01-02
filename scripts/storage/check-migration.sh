#!/usr/bin/env bash
# End-to-end Dev upgrade on a disposable copy with no application writers.
set -euo pipefail
umask 077
export DOCKER_HOST=unix:///var/run/docker.sock LC_ALL=C
unset DOCKER_CONTEXT
here=$(cd -- "$(dirname -- "$0")" && pwd)
scripts=$(dirname "$here")
backend=$(dirname "$scripts")/backend
[[ $# == 3 && $3 == --approve=isolated-storage-migration ]] || {
  echo 'Usage: check-migration.sh SIGNED_PRE_UPGRADE_SNAPSHOT NEW_RESULTS_DIRECTORY --approve=isolated-storage-migration' >&2
  exit 64
}
snapshot=$(realpath -e "$1")
results=$(realpath -m "$2")
anchor=${TEST_STORAGE_AUDIT_AT:?set a populated historical UTC query anchor}
[[ $anchor =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3})?Z$ ]]
[[ $results != "$snapshot/"* && ! -e $results ]]
source "$here/isolated-restore.sh"
source "$scripts/lib/analytics-snapshot.sh"
image=${TEST_STORAGE_IMAGE_ID:-$(service_image ukmesh-full-backend-1 ukmesh-full backend)}
[[ $image =~ ^sha256:[a-f0-9]{64}$ && $(docker image inspect -f '{{.Id}}' "$image") == "$image" ]]
mkdir -m 0700 -- "$results"
function stage_log() {
  echo "$(date -u +%FT%TZ) $*" | tee -a "$results/stages.log"
}
stage_log "Restoring the database pair for $image"
start_storage_restore migration "${MIN_FREE_GB:-25}"
backup_id=dev-$(sha256sum < "$snapshot/SHA256SUMS" | cut -c1-16)
[[ $(sql -c "SELECT relkind FROM pg_class WHERE oid='mesh.packets'::regclass") == r ]]
sql -c 'SELECT max(name) FROM public.schema_migrations' > "$results/source-migration.txt"
function candidate() {
  # The maintenance CLIs require loopback. Share only this temporary
  # database's network namespace and publish no ports to the host.
  local tool=$1 url="postgresql://meshcore:$POSTGRES_PASSWORD@127.0.0.1:5432/$name"
  shift
  DATABASE_URL="$url" MESHCORE_MIGRATE_DATABASE_URL="$url" \
    docker run --rm --network "container:$db" --read-only --cap-drop ALL --security-opt no-new-privileges:true \
      --memory=480m --memory-swap=680m -e DATABASE_URL -e MESHCORE_MIGRATE_DATABASE_URL \
      -e PGOPTIONS='-c work_mem=48MB' "$image" node "dist/tools/$tool.js" "$@"
}
function check_baselines() {
  local dataset database
  for dataset in analytics owner; do
    database=$name
    if [[ $dataset == owner ]]; then database=${name}_owner; fi
    read_analytics_baseline "$db" meshcore "$database" "$here/dev-$dataset.sql" |
      jq -c | cmp "$snapshot/$dataset.json" -
  done
}
function check_grants() {
  {
    echo 'BEGIN;'
    cat "$scripts/bootstrap-main-runtime-grants.sql" "$scripts/full-dev/access-owner-start.sql" \
      "$backend/src/db/owner-auth.sql" "$backend/src/db/migrations/170_device_observers.sql" \
      "$scripts/full-dev/access-owner.sql"
  } | sql -v owner_database="${name}_owner"
  [[ $(docker exec "$db" psql -XqAt -v ON_ERROR_STOP=1 -U meshcore -d "${name}_owner" -c \
    "SELECT has_table_privilege('meshcore_owner','core.device_observers','SELECT')
        AND NOT has_table_privilege('meshcore_api','core.device_observers','SELECT')") == t ]]
}
function profile() {
  stage_log "Profiling $1"
  candidate storageAudit "--at=$anchor" --queries-only > "$results/$1.json"
}
function check_content() {
  sql < "$here/content-proof.sql" > "$results/content.$1"
  sql < "$here/fact-proof.sql" > "$results/facts.$1"
}
function compress() {
  local target
  for target in "$@"; do
    stage_log "Compressing $target"
    "$here/compress-dev.sh" "$target" "$snapshot" "--approve=compress-dev-$target" "$db" "$name"
  done
}
stage_log "Migrating analytics and owner schemas, snapshot $backup_id"
candidate migrate
check_grants
candidate migrate 2>&1 | tee "$results/repeated-migration.log"
grep -q 'no pending migrations' "$results/repeated-migration.log"
check_grants
check_baselines
[[ $(sql -c 'SELECT count(*) FROM timescaledb_information.jobs WHERE scheduled') == 0 ]]
candidate packetStore plan > "$results/plan.json"
jq -e '.active==false and .windows>0 and .observations>0' "$results/plan.json" >/dev/null
candidate compactHistory links index --approve=index-links
profile legacy
stage_log 'Checking all original packet, path, telemetry and fact rows'
check_content before
for target in facts deliveries charts; do
  candidate compactHistory "$target" pack "--approve=pack-$target" --max-batches=100
done
compress packet_paths node_status_samples node_neighbor_samples packets
profile compressed
stage_log 'Copying and checking hourly windows'
candidate packetStore backfill --max-windows=4096 --approve=packet-store-backfill > "$results/backfill.json"
jq -e '.next==null and .checked==.observations' "$results/backfill.json" >/dev/null
# Only the inactive body table is rewritten.
sql -c 'VACUUM (FULL, ANALYZE) packet_store.bodies' \
  -c 'ANALYZE packet_store.packets; ANALYZE packet_store.nodes; ANALYZE packet_store.topics'
stage_log 'Rehearsing the switch with rollback'
candidate packetStore rehearse --approve=packet-store-rehearse > "$results/rollback.json"
jq -e '.active==false and .checked==.observations' "$results/rollback.json" >/dev/null
[[ $(sql -c "SELECT relkind FROM pg_class WHERE oid='mesh.packets'::regclass") == r ]]
[[ $(sql -c 'SELECT count(*) FROM packet_store.cutover') == 0 ]]
stage_log 'Committing the switch on the same restore'
candidate packetStore cutover --approve=packet-store-cutover "--backup-id=$backup_id" > "$results/cutover.json"
jq -e '.active and .checked==.observations' "$results/cutover.json" >/dev/null
candidate packetStore path-indexes --approve=packet-store-path-indexes
candidate packetStore path-residuals --approve=packet-store-path-residuals
check_grants
profile split
compress packets
profile final
stage_log 'Verifying the compressed copy'
candidate migrate 2>&1 | tee "$results/final-migration.log"
grep -q 'no pending migrations' "$results/final-migration.log"
candidate packetStore verify > "$results/references.json"
jq -e --slurpfile cut "$results/cutover.json" '.active and .referencesChecked==$cut[0].checked' \
  "$results/references.json" >/dev/null
check_baselines
check_content after
cmp "$results/content.before" "$results/content.after"
cmp "$results/facts.before" "$results/facts.after"
sql -v as_of="$anchor" < "$here/hash-proof.sql" > "$results/hash-check.txt"
sql < "$here/dev-state.sql" > "$results/state.json"
jq -e '.invalidIndexes==0 and all(.chunks[]; .overdue==0) and all(.policies[]; .scheduled==false)' \
  "$results/state.json" >/dev/null
python3 -B "$here/compare-audits.py" "$results"/{legacy,compressed,split,final}.json > "$results/comparison.json"
if [[ $(sql -c "SELECT NOT EXISTS (SELECT FROM mesh.ingest_observation_archive)
                   AND NOT EXISTS (SELECT FROM mesh.ingest_observation_ledger WHERE created_at < now()-interval '60 days')
                   AND EXISTS (SELECT FROM mesh.ingest_observation_ledger OFFSET 5000)") == t ]]; then
  stage_log 'Checking archival, compression and replay rejection on 5,001 receipts'
  sql < "$here/ledger-proof.sql" > "$results/ledger.log"
  tail -n 1 "$results/ledger.log" | jq -e '.archived==5001 and .historyMatches and .replaysAccepted==0' >/dev/null
  [[ $(sql -c 'SELECT count(*) FROM mesh.ingest_observation_archive') == 0 ]]
else
  stage_log 'Skipping initial archive exercise because this snapshot is outside its preconditions'
fi
stage_log 'Exercising 30-day expiry and rolling it back'
sql < "$here/retention-proof.sql" > "$results/retention.json"
check_baselines
stage_log 'Verified both databases, rollback, committed switch, workloads and complete history'
