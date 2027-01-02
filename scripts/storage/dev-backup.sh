#!/usr/bin/env bash
# Main Dev runtime only. Companions and the independent replay source are
# not live origins. Never take a production backup with this entry point.
set -euo pipefail
umask 077
export DOCKER_HOST=unix:///var/run/docker.sock LC_ALL=C
unset DOCKER_CONTEXT
scripts=$(cd -- "$(dirname -- "$0")/.." && pwd)
cd "$scripts/.."
[[ $# == 0 && ${BACKUP_PROFILE:-} == ukmesh-dev && ${BACKUP_REQUIRE_COMPANIONS:-false} == false ]] || {
  echo 'Expected the ukmesh-dev backup profile without companion stores' >&2; exit 64;
}
output_dir=$(realpath -e "${BACKUP_OUTPUT_DIR:?private local staging directory required}")
encryption_cert=$(realpath -e "${BACKUP_ENCRYPTION_CERT:?backup encryption certificate required}")
signing_key=$(realpath -e "${BACKUP_RECEIPT_SIGNING_KEY:?backup signing key required}")
[[ -d $output_dir && $encryption_cert != "$output_dir/"* && $signing_key != "$output_dir/"* ]]
[[ $(df -B1 --output=avail "$output_dir"|tail -1) -ge ${BACKUP_MIN_FREE_BYTES:-10737418240} ]]
openssl x509 -in "$encryption_cert" -noout
openssl pkey -in "$signing_key" -noout
function owned_service() {
  local description
  description=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}:{{index .Config.Labels "com.docker.compose.service"}}:{{.State.Running}}' "$1")
  [[ "$description" == "$2:$3:true" ]] || { echo "Unexpected service $1" >&2; exit 65; }
}
owned_service ukmesh-sample-db ukmesh-sample db
owned_service ukmesh-sample-redis ukmesh-sample redis
owned_service ukmesh-sample-mqtt ukmesh-sample mqtt
owned_service ukmesh-full-mesh-health-check-1 ukmesh-full mesh-health-check
owned_service ukmesh-full-backend-1 ukmesh-full backend
owned_service ukmesh-full-mqtt-ingest-1 ukmesh-full mqtt-ingest
application_image_id=$(docker inspect -f '{{.Image}}' ukmesh-full-backend-1)
source_revision=$(git rev-parse HEAD)
[[ $(docker image inspect "$application_image_id" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}') == "$source_revision" ]]
# Do not publish the rendered configuration or DSNs. Pin this backup to the
# original managed pair, including the actual input and API connections.
docker inspect ukmesh-full-backend-1 ukmesh-full-mqtt-ingest-1 |jq -e '
  all(.[];
    (.Config.Env | any(test("^DATABASE_URL=postgres(ql)?://[^/]+@ukmesh-sample-db:5432/meshcore([?]|$)"))) and
    (.Config.Env | any(test("^OWNER_DATABASE_URL=postgres(ql)?://[^/]+@ukmesh-sample-db:5432/meshcore_owner_auth([?]|$)")))
  )' >/dev/null
started_at=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
backup_id="backup-$(date -u +%Y%m%dT%H%M%SZ)-${source_revision:0:12}"
tmp_dir=$(mktemp -d)
payload_dir="$tmp_dir/payload"
mkdir "$payload_dir"
# Only our new staged files may be removed on a failure.
staging=$(mktemp -d "$output_dir/.dev-backup-XXXXXXXX")
destination="$output_dir"
output_dir="$staging"
trap 'rm -rf -- "$tmp_dir" "$staging"' EXIT
source "$scripts/lib/analytics-snapshot.sh"
echo 'Capturing the Dev application and sample infrastructure'
mkdir "$tmp_dir/runtime" "$tmp_dir/infra" "$tmp_dir/mosquitto" "$tmp_dir/redis"
docker inspect ukmesh-full-backend-1 ukmesh-full-mqtt-ingest-1 ukmesh-full-mesh-health-check-1 \
  |jq 'map({Name,Image,Config,Mounts})' >"$tmp_dir/runtime/dev-services.json"
docker inspect ukmesh-sample-db ukmesh-sample-redis ukmesh-sample-mqtt \
  |jq 'map({Name,Image,Config,Mounts})' >"$tmp_dir/infra/dev-infrastructure.json"
printf '%s\n' "$application_image_id" >"$payload_dir/dev-image-id.txt"
docker image save "$application_image_id" | gzip -1 >"$payload_dir/dev-image.tar.gz"
tar -czf "$payload_dir/configuration.tgz" docker-compose.yml Dockerfile.backend scripts/full-dev/compose.yml \
  scripts/full-dev/environment.sh scripts/full-dev/runtime.sh scripts/full-dev/access*.sql \
  scripts/bootstrap-*.sql scripts/restore-drill.sh scripts/storage scripts/lib/restore-*.sh \
  scripts/lib/restore-*.mjs scripts/lib/restore-mqtt.cjs scripts/lib/restore-owner-grants.sql scripts/lib/analytics-snapshot.sh \
  scripts/lib/seal-backup.sh scripts/lib/healthcheck-snapshot.cjs scripts/local-backup.sh scripts/offsite_backup.py \
  backend/src/db/schema backend/src/db/migrations backend/src/db/owner-auth.sql -C "$tmp_dir/runtime" dev-services.json
tar -czf "$payload_dir/infra-configuration.tgz" docker-compose.postgres.yml scripts/local-sample/compose.yml \
  scripts/local-sample/mosquitto-test.conf scripts/local-sample/mosquitto-lifecycle.sh \
  scripts/local-sample/mosquitto-acl scripts/local-sample/README.md -C "$tmp_dir/infra" dev-infrastructure.json
docker exec -i ukmesh-full-mesh-health-check-1 node - /app/data \
  <"$scripts/lib/healthcheck-snapshot.cjs" >"$payload_dir/health-check.json"

echo 'Creating consistent Dev database dumps'
owner_layout=separate
dump_analytics_snapshot ukmesh-sample-db meshcore meshcore "$scripts/storage/dev-analytics.sql" \
  "$payload_dir/analytics.dump" "$tmp_dir/analytics-baseline.json"
dump_postgres_snapshot ukmesh-sample-db meshcore meshcore_owner_auth "$scripts/storage/dev-owner.sql" \
  "$payload_dir/owner-auth.dump" "$payload_dir/dev-owner-baseline.json" 'select(.accounts>=0 and .nodes>=0)'
schema_version=$(docker exec ukmesh-sample-db psql -XqAt -U meshcore -d meshcore -v ON_ERROR_STOP=1 \
  -c "SELECT max(split_part(name,'_',1)::int) FROM public.schema_migrations WHERE name ~ '^[0-9]+_'")
echo 'Taking a Redis point-in-time snapshot and flushing broker persistence'
docker exec ukmesh-sample-redis redis-cli --rdb - >"$tmp_dir/redis/dump.rdb"
test -s "$tmp_dir/redis/dump.rdb"
tar -C "$tmp_dir/redis" -czf "$payload_dir/redis-state.tgz" dump.rdb
mosquitto_image_id=$(docker inspect --format '{{.Image}}' ukmesh-sample-mqtt)
docker image save "$mosquitto_image_id" | gzip -1 >"$payload_dir/mosquitto-image.tar.gz"
# PID 1 is the lifecycle wrapper. Signal the sole broker child and require
# an atomically replaced persistence file before reading its contents.
docker exec ukmesh-sample-mqtt sh -ec '
  set -- $(pidof mosquitto)
  test "$#" -eq 1
  cd /mosquitto/data
  before=$(stat -c %i mosquitto.db 2>/dev/null || echo absent)
  kill -USR1 "$1"
  for i in 1 2 3 4 5 6 7 8 9 10; do
    if test -s mosquitto.db && test "$(stat -c %i mosquitto.db)" != "$before"; then
      exec tar -czf - mosquitto.db
    fi
    sleep 1
  done
  exit 75
' >"$payload_dir/mosquitto-state.tgz"
docker exec ukmesh-sample-mqtt cat /mosquitto/config/mosquitto.conf >"$tmp_dir/mosquitto/mosquitto.conf"
cmp "$tmp_dir/mosquitto/mosquitto.conf" scripts/local-sample/mosquitto-test.conf
docker exec ukmesh-full-backend-1 cat /mosquitto/config/acl >"$tmp_dir/mosquitto/acl"
tar -C "$tmp_dir" -czf "$payload_dir/mosquitto-config.tgz" mosquitto
[[ $(docker inspect -f '{{.Image}}' ukmesh-full-backend-1) == "$application_image_id" ]]
# Publish a distinct profile. The drill requires a signed Dev marker and an
# independently selected immutable local backend image ID for this archive.
companion_datasets='["ukmesh_dev"]'
cms_part_bytes=33554432
source "$scripts/lib/seal-backup.sh" >"$tmp_dir/seal.log"
for suffix in .tar.gz.cms .receipt.json .receipt.json.sig; do
  [[ ! -e "$destination/$backup_id$suffix" ]]
done
for suffix in .tar.gz.cms .receipt.json .receipt.json.sig; do
  ln "$staging/$backup_id$suffix" "$destination/"
done
sync "$destination"
echo "Encrypted Dev backup published in $destination ($backup_id)"
