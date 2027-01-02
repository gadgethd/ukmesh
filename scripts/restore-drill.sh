#!/usr/bin/env bash
set -euo pipefail
umask 077

# Include archive authentication and verification in the measured restore time.
restore_started_epoch="$(date +%s)"
restore_started_at="$(date -u -d "@$restore_started_epoch" +%Y-%m-%dT%H:%M:%S.000Z)"

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
project_dir="$(cd -- "${script_dir}/.." && pwd)"
archive_path="${1:?usage: restore-drill.sh <archive.cms> <backup-receipt.json>}"
backup_receipt="${2:?usage: restore-drill.sh <archive.cms> <backup-receipt.json>}"
backup_signature="${BACKUP_RECEIPT_SIGNATURE:-${backup_receipt}.sig}"
backup_verify_key="${BACKUP_RECEIPT_VERIFY_KEY:?BACKUP_RECEIPT_VERIFY_KEY is required}"
decryption_cert="${BACKUP_DECRYPTION_CERT:?BACKUP_DECRYPTION_CERT is required}"
decryption_key="${BACKUP_DECRYPTION_KEY:?BACKUP_DECRYPTION_KEY is required}"
restore_signing_key="${RESTORE_RECEIPT_SIGNING_KEY:?RESTORE_RECEIPT_SIGNING_KEY is required}"
restore_verify_key="${RESTORE_RECEIPT_VERIFY_KEY:?RESTORE_RECEIPT_VERIFY_KEY is required}"
# The receipt, its signature, and the key that verifies it must never travel
# together: a swapped receipt that carries its own verify key verifies itself.
# The key is provisioned separately and pinned here by fingerprint.
restore_verify_key_sha256="${RESTORE_RECEIPT_VERIFY_KEY_SHA256:?RESTORE_RECEIPT_VERIFY_KEY_SHA256 is required (out-of-band pin for the receipt verify key)}"
receipt_dir="${RESTORE_RECEIPT_DIR:?RESTORE_RECEIPT_DIR is required}"

timescale_image="timescale/timescaledb@sha256:22e8a5ae7aef121d1537afe946dd7cc5deeeb63ab36ce19849d671bd3b663509"
redis_image="redis@sha256:8b81dd37ff027bec4e516d41acfbe9fe2460070dc6d4a4570a2ac5b9d59df065"
mosquitto_image="eclipse-mosquitto@sha256:9cfdd46ad59f3e3e5f592f6baf57ab23e1ad00605509d0f5c1e9b179c5314d87"
busybox_image="busybox@sha256:9532d8c39891ca2ecde4d30d7710e01fb739c87a8b9299685c63704296b16028"

for command in docker openssl jq tar sha256sum stat head realpath git; do
  command -v "$command" >/dev/null || {
    echo "required command is unavailable: $command" >&2
    exit 69
  }
done
application_source_revision="$(git -C "$project_dir" rev-parse HEAD)"
dev_drill=false
if [[ ${BACKUP_PROFILE:-live} == ukmesh-dev ]]; then
  # Dev is built locally. Require the separately selected immutable image
  # and a signed Dev-only dataset marker. Never build from a dirty tree.
  [[ ${RESTORE_DEV_IMAGE_ID:-} =~ ^sha256:[0-9a-f]{64}$ && -z ${RESTORE_BACKEND_IMAGE:-} ]] || {
    echo "Set RESTORE_DEV_IMAGE_ID to the exact Dev backend image ID" >&2; exit 78;
  }
  dev_drill=true
  export DOCKER_HOST=unix:///var/run/docker.sock
  unset DOCKER_CONTEXT
elif [[ ${BACKUP_PROFILE:-live} != live ]]; then
  echo "Unknown backup profile" >&2; exit 64
elif [ -n "$(git -C "$project_dir" status --porcelain --untracked-files=normal)" ]; then
  echo "restore verification requires a clean candidate checkout so its application image identifies one source revision" >&2
  exit 78
fi
for path in \
  "$archive_path" "$backup_receipt" "$backup_signature" "$backup_verify_key" \
  "$decryption_cert" "$decryption_key" "$restore_signing_key" "$restore_verify_key"; do
  test -r "$path" || {
    echo "required restore input is not readable: $path" >&2
    exit 66
  }
done
source "$script_dir/lib/restore-receipt-key.sh"
check_restore_key_location "$restore_verify_key" "$receipt_dir"
restore_verify_key_sha256="$(verify_restore_key_fingerprint "$restore_verify_key" "$restore_verify_key_sha256")"

openssl dgst -sha256 -verify "$backup_verify_key" \
  -signature "$backup_signature" "$backup_receipt" >/dev/null

test "$(jq -r '.format' "$backup_receipt")" = "meshcore-backup-receipt-v1"
test "$(jq -r '.status' "$backup_receipt")" = "complete"
jq -e --argjson dev "$dev_drill" '((.datasets // []) | any(.=="ukmesh_dev")) == $dev' \
  "$backup_receipt" >/dev/null || { echo "Signed backup profile mismatch" >&2; exit 65; }
backup_id="$(jq -r '.backup_id' "$backup_receipt")"
source_revision="$(jq -r '.source_revision' "$backup_receipt")"
expected_archive_sha="$(jq -r '.archive_sha256' "$backup_receipt")"
backup_completed_at="$(jq -r '.completed_at' "$backup_receipt")"
encryption_format="$(jq -r '.encryption' "$backup_receipt")"
case "$source_revision" in
  [0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]*) ;;
  *) echo "backup receipt has an invalid source revision" >&2; exit 65 ;;
esac
actual_archive_sha="$(sha256sum "$archive_path" | awk '{print $1}')"
test "$actual_archive_sha" = "$expected_archive_sha" || {
  echo "encrypted archive checksum does not match its signed receipt" >&2
  exit 65
}

# This drill uses generated container names on a private network; all restore
# and smoke commands target those disposable containers directly.
run_id="meshcore-restore-$$"
network_name="${run_id}-network"
postgres_name="${run_id}-postgres"
redis_name="${run_id}-redis"
mosquitto_name="${run_id}-mosquitto"
backend_name="${run_id}-backend"
postgres_volume="${run_id}-postgres-data"
redis_volume="${run_id}-redis-data"
mosquitto_volume="${run_id}-mosquitto-data"
mosquitto_config_volume="${run_id}-mosquitto-config"
application_image="${run_id}-application"
tmp_dir="$(mktemp -d)"
payload_dir="$tmp_dir/payload"
restore_password="$(openssl rand -hex 24)"
restore_jwt="$(openssl rand -hex 32)"
receipt_partial=""
signature_partial=""
receipt_publish_started="false"
receipt_publish_complete="false"
previous_receipt_dir="$tmp_dir/previous-receipt"

cleanup() {
  if [ "$receipt_publish_started" = "true" ] \
    && [ "$receipt_publish_complete" != "true" ]; then
    for receipt_name in latest.json latest.json.sig; do
      if [ -f "$previous_receipt_dir/$receipt_name" ]; then
        cp -p "$previous_receipt_dir/$receipt_name" "$receipt_dir/$receipt_name"
      else
        rm -f -- "$receipt_dir/$receipt_name"
      fi
    done
  fi
  for incomplete_receipt in \
    "$receipt_partial" "$signature_partial"; do
    if [ -n "$incomplete_receipt" ]; then
      rm -f -- "$incomplete_receipt"
    fi
  done
  docker rm -fv \
    "$backend_name" "$mosquitto_name" "$redis_name" "$postgres_name" \
    >/dev/null 2>&1 || true
  docker network rm "$network_name" >/dev/null 2>&1 || true
  docker volume rm \
    "$postgres_volume" "$redis_volume" "$mosquitto_volume" "$mosquitto_config_volume" \
    >/dev/null 2>&1 || true
  if [[ -n "${legacy_broker_tag:-}" ]]; then docker image rm "$legacy_broker_tag" >/dev/null 2>&1 || true; fi
  docker image rm "$application_image" >/dev/null 2>&1 || true
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

mkdir -p "$payload_dir"
decrypt_chunked_archive() {
  local magic chunk_length chunk_bytes encrypted_chunk actual_chunk_bytes
  exec 3<"$archive_path"
  IFS= read -r magic <&3
  test "$magic" = "MESHCORE-CMS-CHUNKS-v1" || {
    echo "invalid chunked backup archive header" >&2
    return 65
  }
  encrypted_chunk="$tmp_dir/encrypted-restore-part.cms"
  while IFS= read -r chunk_length <&3; do
    [[ "$chunk_length" =~ ^[0-9]{20}$ ]] || {
      echo "invalid encrypted backup chunk length" >&2
      return 65
    }
    chunk_bytes="$((10#$chunk_length))"
    if [ "$chunk_bytes" -eq 0 ]; then
      if IFS= read -r -n 1 _trailing_byte <&3; then
        echo "unexpected trailing data after backup chunk terminator" >&2
        return 65
      fi
      return 0
    fi
    if [ "$chunk_bytes" -gt 268435456 ]; then
      echo "encrypted backup chunk exceeds the restore memory bound" >&2
      return 65
    fi
    head -c "$chunk_bytes" <&3 >"$encrypted_chunk"
    actual_chunk_bytes="$(stat -c '%s' "$encrypted_chunk")"
    test "$actual_chunk_bytes" -eq "$chunk_bytes" || {
      echo "truncated encrypted backup chunk" >&2
      return 65
    }
    openssl cms -decrypt -binary -inform DER \
      -in "$encrypted_chunk" \
      -recip "$decryption_cert" \
      -inkey "$decryption_key"
  done
  echo "encrypted backup archive has no terminator" >&2
  return 65
}

case "$encryption_format" in
  CMS-AES-256-CBC-CHUNKED-v1)
    decrypt_chunked_archive | tar -C "$payload_dir" -xzf -
    ;;
  CMS-AES-256-CBC)
    openssl cms -decrypt -binary -inform DER \
      -in "$archive_path" \
      -recip "$decryption_cert" \
      -inkey "$decryption_key" |
      tar -C "$payload_dir" -xzf -
    ;;
  *)
    echo "unsupported backup encryption format: $encryption_format" >&2
    exit 65
    ;;
esac

manifest_path="$payload_dir/manifest.json"
jq -e '.format == "meshcore-backup-manifest-v1" and (.files | type == "object")' \
  "$manifest_path" >/dev/null
jq -e --argjson dev "$dev_drill" '((.datasets // []) | any(.=="ukmesh_dev")) == $dev' \
  "$manifest_path" >/dev/null || { echo "Archive profile mismatch" >&2; exit 65; }
while IFS= read -r payload_name; do
  if ! [[ "$payload_name" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
    echo "unsafe payload name in backup manifest: $payload_name" >&2
    exit 65
  fi
  payload_path="$payload_dir/$payload_name"
  test -f "$payload_path" || {
    echo "missing payload declared by backup manifest: $payload_name" >&2
    exit 65
  }
  expected_payload_sha="$(
    jq -r --arg name "$payload_name" '.files[$name].sha256' "$manifest_path"
  )"
  expected_payload_bytes="$(
    jq -r --arg name "$payload_name" '.files[$name].bytes' "$manifest_path"
  )"
  actual_payload_sha="$(sha256sum "$payload_path" | awk '{print $1}')"
  actual_payload_bytes="$(stat -c '%s' "$payload_path")"
  if [ "$actual_payload_sha" != "$expected_payload_sha" ] \
    || [ "$actual_payload_bytes" != "$expected_payload_bytes" ]; then
    echo "payload integrity mismatch: $payload_name" >&2
    exit 65
  fi
done < <(jq -r '.files | keys[]' "$manifest_path")
case "$(jq -r '.owner_layout // "legacy"' "$manifest_path")" in
  consolidated) owner_db=meshcore ;;
  separate) owner_db=meshcore_owner_auth ;;
  legacy) owner_db="${RESTORE_OWNER_DATABASE:?Set RESTORE_OWNER_DATABASE for archives without owner layout metadata}" ;;
  *) echo "Unknown owner layout in backup manifest" >&2; exit 65 ;;
esac
owner_payload=()
case "$owner_db" in
  meshcore) ;;
  meshcore_owner_auth) owner_payload=(owner-auth.dump) ;;
  *) echo "Unsupported restored owner database" >&2; exit 65 ;;
esac
for required_payload in \
  analytics.dump "${owner_payload[@]}" redis-state.tgz mosquitto-state.tgz \
  mosquitto-config.tgz configuration.tgz infra-configuration.tgz health-check.json; do
  jq -e --arg name "$required_payload" '.files[$name] != null' \
    "$manifest_path" >/dev/null || {
      echo "missing backup payload: $required_payload" >&2
      exit 65
    }
done
bash "$script_dir/lib/restore-healthcheck.sh" "$payload_dir/health-check.json" "$tmp_dir/health-check-data"
infra_configuration_members="$(tar -tzf "$payload_dir/infra-configuration.tgz")"
configuration_members="$(tar -tzf "$payload_dir/configuration.tgz")"
mosquitto_configuration_members="$(tar -tzf "$payload_dir/mosquitto-config.tgz")"
mosquitto_files=(mosquitto/mosquitto.conf mosquitto/acl)
redis_appendonly=yes
if [[ "$dev_drill" == true ]]; then
  [[ $source_revision == "$application_source_revision" && $owner_db == meshcore_owner_auth ]]
  jq -e '.files["dev-image-id.txt"] and .files["dev-image.tar.gz"] and .files["dev-owner-baseline.json"]' \
    "$manifest_path" >/dev/null
  [[ $(cat "$payload_dir/dev-image-id.txt") == "$RESTORE_DEV_IMAGE_ID" ]]
  infra_files=(docker-compose.postgres.yml scripts/local-sample/compose.yml scripts/local-sample/mosquitto-test.conf
    scripts/local-sample/mosquitto-lifecycle.sh scripts/local-sample/mosquitto-acl dev-infrastructure.json)
  configuration_files=(docker-compose.yml scripts/full-dev/compose.yml scripts/full-dev/environment.sh
    Dockerfile.backend backend/src/db/schema/base.sql scripts/storage/dev-backup.sh scripts/restore-drill.sh dev-services.json)
  # A Dev capture uses a complete RDB checkpoint. Starting with a fresh
  # append-only log instead would ignore the restored snapshot.
  redis_appendonly=no
else
  infra_files=(.env docker-compose.yml README.md ROLLBACK.md)
  configuration_files=(.env docker-compose.yml docker-compose.live.yml docker-compose.ci.yml
    Dockerfile.backend Dockerfile.mosquitto-reloader
    anubis/botPolicy.yaml logging/prometheus.yml logging/alertmanager.yml
    backend/src/db/schema/base.sql scripts/backup.sh scripts/restore-drill.sh scripts/sync-latest.sh
    scripts/replace-container.sh)
  mosquitto_files+=(mosquitto/passwd)
fi
for required_infra_configuration in "${infra_files[@]}"; do
  grep -Fx "$required_infra_configuration" \
    <<<"$infra_configuration_members" >/dev/null || {
      echo "missing protected infra recovery configuration: $required_infra_configuration" >&2
      exit 65
    }
done
for required_configuration in "${configuration_files[@]}"; do
  grep -Fx "$required_configuration" <<<"$configuration_members" >/dev/null || {
    echo "missing protected recovery configuration: $required_configuration" >&2
    exit 65
  }
done
for required_mosquitto_configuration in "${mosquitto_files[@]}"; do
  grep -Fx "$required_mosquitto_configuration" \
    <<<"$mosquitto_configuration_members" >/dev/null || {
      echo "missing Mosquitto recovery configuration: $required_mosquitto_configuration" >&2
      exit 65
    }
done

docker network create --internal "$network_name" >/dev/null
docker volume create "$postgres_volume" >/dev/null
docker volume create "$redis_volume" >/dev/null
docker volume create "$mosquitto_volume" >/dev/null
docker volume create "$mosquitto_config_volume" >/dev/null

postgres_limits=(--memory=5g --memory-swap=5g --shm-size=1g)
if [[ "$dev_drill" == true ]]; then
  postgres_limits=(--memory=1152m --memory-swap=1600m --shm-size=384m)
fi
docker run -d \
  --name "$postgres_name" \
  --cpus=2 "${postgres_limits[@]}" \
  --network "$network_name" \
  --network-alias timescaledb \
  -e POSTGRES_DB=meshcore \
  -e POSTGRES_USER=meshcore \
  -e "POSTGRES_PASSWORD=$restore_password" \
  -v "$postgres_volume:/var/lib/postgresql/data" \
  "$timescale_image" \
  postgres -c autovacuum=off \
    -c max_wal_size=1GB -c wal_compression=on -c shared_buffers=128MB \
    -c maintenance_work_mem=64MB -c work_mem=4MB -c jit=off \
    -c max_parallel_workers_per_gather=0 -c max_wal_senders=0 -c wal_level=minimal \
    -c max_connections=50 \
    -c max_parallel_maintenance_workers=0 >/dev/null
for _ in $(seq 1 240); do
  postgres_logs="$(docker logs "$postgres_name" 2>&1)"
  if grep -q 'PostgreSQL init process complete' <<<"$postgres_logs" &&
    docker exec "$postgres_name" pg_isready -U meshcore -d meshcore >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
postgres_logs="$(docker logs "$postgres_name" 2>&1)"
grep -q 'PostgreSQL init process complete' <<<"$postgres_logs"
docker exec "$postgres_name" pg_isready -U meshcore -d meshcore >/dev/null
for bootstrap in bootstrap-backend-roles.sql bootstrap-reader-roles.sql; do
  docker exec -i "$postgres_name" psql -Xq -v ON_ERROR_STOP=1 -U meshcore -d meshcore \
    < "$project_dir/scripts/$bootstrap" >/dev/null
done
timescale_evidence="$tmp_dir/timescale-restore.jsonl"
: >"$timescale_evidence"
restore_database() {
  local database="$1" dump_path="$2" toc_path jobs_before extension_version
  local -a acl_options=()
  if [[ "$database" == restore_beacon_* ]]; then acl_options=(--no-acl); fi
  toc_path="$tmp_dir/${database}-restore.toc"
  docker exec -i "$postgres_name" pg_restore --list <"$dump_path" >"$toc_path"
  if awk '$4 == "EXTENSION" && $6 == "timescaledb" { found = 1 } END { exit !found }' "$toc_path"; then
    docker exec "$postgres_name" psql -U meshcore -d "$database" -v ON_ERROR_STOP=1 \
      -c 'CREATE EXTENSION IF NOT EXISTS timescaledb; SELECT timescaledb_pre_restore();' >/dev/null
    docker exec -i "$postgres_name" pg_restore \
      -U meshcore -d "$database" --no-owner "${acl_options[@]}" --exit-on-error <"$dump_path"
    jobs_before="$(docker exec "$postgres_name" psql -U meshcore -d "$database" -v ON_ERROR_STOP=1 -Atc \
      "SELECT COALESCE(json_agg(json_build_object('job_id', job_id, 'proc_schema', proc_schema, 'proc_name', proc_name, 'scheduled', scheduled) ORDER BY job_id), '[]'::json) FROM timescaledb_information.jobs")"
    # Retain the restored scheduling inventory, then prevent retention or other
    # jobs from changing this isolated copy as restore mode is released.
    docker exec "$postgres_name" psql -U meshcore -d "$database" -v ON_ERROR_STOP=1 \
      -c 'SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs; SELECT timescaledb_post_restore();' >/dev/null
    test "$(docker exec "$postgres_name" psql -U meshcore -d "$database" -Atc \
      'SELECT COUNT(*) FROM timescaledb_information.jobs WHERE scheduled')" = 0
    test "$(docker exec "$postgres_name" psql -U meshcore -d "$database" -Atc \
      'SHOW timescaledb.restoring')" = off
    extension_version="$(docker exec "$postgres_name" psql -U meshcore -d "$database" -Atc \
      "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")"
    jq -n --arg database "$database" --arg version "$extension_version" --argjson jobs "$jobs_before" \
      '{database: $database, version: $version, original_jobs: $jobs, jobs_disabled_in_drill: true, restore_mode_off: true}' \
      >>"$timescale_evidence"
  else
    docker exec -i "$postgres_name" pg_restore \
      -U meshcore -d "$database" --no-owner "${acl_options[@]}" --exit-on-error <"$dump_path"
  fi
  for _ in $(seq 1 60); do
    if docker exec -e 'PGOPTIONS=-c statement_timeout=3000' "$postgres_name" \
      psql -XqAt -v ON_ERROR_STOP=1 -U meshcore -d "$database" -c 'SELECT 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo 'Restored PostgreSQL did not answer a query' >&2
  return 75
}
# The main database dump can contain grants to the companion reader roles.
docker exec "$postgres_name" psql -Xq -v ON_ERROR_STOP=1 -U meshcore -d meshcore \
  -c 'CREATE ROLE ukmesh2_beacon_source NOLOGIN; CREATE ROLE ukmesh2_corescope_source NOLOGIN; CREATE ROLE ukmesh2_beacon_runtime NOLOGIN;'
restore_database meshcore "$payload_dir/analytics.dump"
if [[ "$owner_db" == meshcore_owner_auth ]]; then
  docker exec "$postgres_name" createdb -U meshcore "$owner_db"
  restore_database "$owner_db" "$payload_dir/owner-auth.dump"
fi
companion_datasets='[]'
if jq -e '.datasets | any(. == "corescope_projection" or . == "beacon_projection" or . == "beacon_native")' "$manifest_path" >/dev/null; then
  companion_datasets='["corescope_projection","beacon_native","beacon_projection"]'
  jq -e --argjson companions "$companion_datasets" '.datasets | contains($companions)' "$manifest_path" >/dev/null
  jq -e '.files["companion-layout.json"] and .files["corescope-projection.tgz"]' "$manifest_path" >/dev/null
  while IFS= read -r layout; do
    jq -e --arg dump "beacon-$layout.dump" --arg proof "beacon-$layout-baseline.json" \
      '.files[$dump] and .files[$proof]' "$manifest_path" >/dev/null
  done < <(jq -r '.[]' "$payload_dir/companion-layout.json")
  source "$script_dir/lib/analytics-snapshot.sh"
  source "$script_dir/lib/companion-recovery.sh"
  restore_companions "$postgres_name" meshcore "$payload_dir" "$tmp_dir" restore_database
elif [[ ${BACKUP_REQUIRE_COMPANIONS:-false} == true ]]; then
  echo "Archive lacks the required companion stores" >&2; exit 65
fi
echo "PostgreSQL datasets restored."

echo "Restoring Redis durable state..."
docker run --rm -i \
  -v "$redis_volume:/restore" \
  "$busybox_image" \
  sh -ec 'tar -C /restore -xzf -' \
  <"$payload_dir/redis-state.tgz" >/dev/null
docker run -d \
  --name "$redis_name" \
  --network "$network_name" \
  --network-alias redis \
  -v "$redis_volume:/data" \
  "$redis_image" \
  redis-server \
  --requirepass "$restore_password" \
  --appendonly "$redis_appendonly" \
  --appendfsync everysec \
  --maxmemory-policy noeviction >/dev/null
redis_ready="false"
for _ in $(seq 1 60); do
  redis_ping="$(docker exec "$redis_name" redis-cli -a "$restore_password" --no-auth-warning ping \
    2>/dev/null || true)"
  if grep -Fxq PONG <<<"$redis_ping"; then
    redis_ready="true"
    break
  fi
  sleep 0.5
done
if [ "$redis_ready" != "true" ]; then
  echo "restored Redis did not become ready" >&2
  docker logs "$redis_name" >&2 || true
  exit 75
fi
if [[ "$dev_drill" == true ]]; then
  docker exec "$redis_name" redis-check-rdb /data/dump.rdb >/dev/null
fi
echo "Redis durable state restored."

echo "Restoring Mosquitto configuration and durable state..."
mkdir -p "$tmp_dir/mosquitto"
tar -C "$tmp_dir" -xzf "$payload_dir/mosquitto-config.tgz"
if [[ "$dev_drill" == true ]]; then
  # The isolated sample uses its two anonymous listeners. Only the disposable
  # copy needs a password file for the generic one-use QoS probe.
  cmp "$tmp_dir/mosquitto/mosquitto.conf" "$project_dir/scripts/local-sample/mosquitto-test.conf"
  [[ ! -e "$tmp_dir/mosquitto/passwd" && ! -L "$tmp_dir/mosquitto/passwd" ]]
  : >"$tmp_dir/mosquitto/passwd"
fi
for mosquitto_config_name in mosquitto.conf acl passwd; do
  mosquitto_config_path="$tmp_dir/mosquitto/$mosquitto_config_name"
  test -f "$mosquitto_config_path" && test ! -L "$mosquitto_config_path" || {
    echo "unsafe restored Mosquitto configuration: $mosquitto_config_name" >&2
    exit 65
  }
  chmod 0644 "$mosquitto_config_path"
done
# mktemp plus umask 077 makes the bind-mount root inaccessible to Mosquitto's
# uid. The parent remains 0700 on the host, while this signed, short-lived
# child directory is traversable only through the container's read-only bind.
chmod 0755 "$tmp_dir/mosquitto"
broker_files=(mosquitto.conf acl passwd)
if [[ -d "$tmp_dir/mosquitto/enrolled-users" ]]; then
  broker_files+=(enrolled-users)
fi
tar -C "$tmp_dir/mosquitto" -cf - "${broker_files[@]}" \
  | docker run --rm -i \
      -v "$mosquitto_config_volume:/restore" \
      "$busybox_image" \
      sh -ec 'tar -C /restore -xf -; if [ -d /restore/enrolled-users ]; then chown -R 1883:1883 /restore/enrolled-users; fi' >/dev/null
docker run --rm -i \
  -v "$mosquitto_volume:/restore" \
  "$busybox_image" \
  sh -ec 'tar -C /restore -xzf -; chown -R 1883:1883 /restore' \
  <"$payload_dir/mosquitto-state.tgz" \
  >/dev/null
if jq -e 'has("mosquitto_image_id") or (.files | has("mosquitto-image.tar.gz"))' "$manifest_path" >/dev/null; then
  mosquitto_image="$(jq -er '.mosquitto_image_id | select(type == "string" and test("^sha256:[0-9a-f]{64}$"))' "$manifest_path")"
  jq -e '.files["mosquitto-image.tar.gz"]' "$manifest_path" >/dev/null
  if ! docker image inspect "$mosquitto_image" >/dev/null 2>&1; then
    docker image load --input "$payload_dir/mosquitto-image.tar.gz" >/dev/null
  fi
  test "$(docker image inspect "$mosquitto_image" --format '{{.Id}}')" = "$mosquitto_image"
elif grep -Eq '^[[:space:]]*global_plugin[[:space:]]+/usr/lib/ukmesh_session_scope[.]so([[:space:]]|$)' "$tmp_dir/mosquitto/mosquitto.conf"; then
  # Older backups predate the image payload. Their enrollment configuration
  # requires the matching plugin absent from the stock broker.
  legacy_broker_tag="${run_id}-enrollment"
  docker build --tag "$legacy_broker_tag" "$project_dir/mosquitto/enrollment" >/dev/null
  mosquitto_image="$legacy_broker_tag"
fi
# Add a one-run account to the disposable config volume only. Keep the
# signed backup intact and avoid reading or exporting any real credentials.
export DRILL_USERNAME="drill-$(openssl rand -hex 12)"
export DRILL_PASSWORD="$(openssl rand -hex 20)"
docker run --rm --network none --user 0 --entrypoint sh \
  -e DRILL_USERNAME -e DRILL_PASSWORD -v "$mosquitto_config_volume:/restore" \
  "$mosquitto_image" -ec '
    mosquitto_passwd -b /restore/passwd "$DRILL_USERNAME" "$DRILL_PASSWORD" >/dev/null
    printf "\nuser %s\ntopic readwrite restore-drill/%s\n" "$DRILL_USERNAME" "$DRILL_USERNAME" >>/restore/acl
    chown 1883:1883 /restore/passwd /restore/acl
    chmod 0600 /restore/passwd
  '
docker run -d \
  --name "$mosquitto_name" \
  --network "$network_name" \
  --network-alias mosquitto \
  -v "$mosquitto_config_volume:/mosquitto/config:ro" \
  -v "$mosquitto_volume:/mosquitto/data" \
  "$mosquitto_image" >/dev/null
if [[ "$dev_drill" == true ]]; then
  if ! docker image inspect "$RESTORE_DEV_IMAGE_ID" >/dev/null 2>&1; then
    docker image load --input "$payload_dir/dev-image.tar.gz" >/dev/null
  fi
  [[ $(docker image inspect "$RESTORE_DEV_IMAGE_ID" --format '{{.Id}}') == "$RESTORE_DEV_IMAGE_ID" ]]
  revision=$(docker image inspect "$RESTORE_DEV_IMAGE_ID" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')
  [[ "$revision" == "$application_source_revision" ]]
  docker tag "$RESTORE_DEV_IMAGE_ID" "$application_image"
elif [[ -n "${RESTORE_BACKEND_IMAGE:-}" ]]; then
  [[ "$RESTORE_BACKEND_IMAGE" =~ @sha256:[0-9a-f]{64}$ ]] || { echo 'Expected a pinned restore image' >&2; exit 1; }
  revision="$(docker image inspect "$RESTORE_BACKEND_IMAGE" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')"
  [[ "$revision" == "$application_source_revision" ]] || { echo 'Restore image revision mismatch' >&2; exit 1; }
  docker tag "$RESTORE_BACKEND_IMAGE" "$application_image"
else
  echo "Building current application for migration and smoke verification..."
  docker build \
    --file "$project_dir/Dockerfile.backend" \
    --build-arg "SOURCE_REVISION=$application_source_revision" \
    --tag "$application_image" \
    "$project_dir" >/dev/null
fi
application_image_id="$(docker image inspect "$application_image" --format '{{.Id}}')"
docker run --rm -i -e DRILL_USERNAME -e DRILL_PASSWORD --network "container:$mosquitto_name" \
  -v "$script_dir/lib/restore-mqtt.cjs:/app/restore-mqtt.cjs:ro" \
  "$application_image" node /app/restore-mqtt.cjs <"$tmp_dir/mosquitto/mosquitto.conf"
unset DRILL_PASSWORD DRILL_USERNAME
echo "Mosquitto restored and QoS 1 MQTT delivery verified."
database_url="postgresql://meshcore:${restore_password}@timescaledb:5432/meshcore"
owner_password="$(openssl rand -hex 24)"
owner_database_url="postgresql://meshcore_owner:${owner_password}@timescaledb:5432/$owner_db"
docker exec -i "$postgres_name" psql -Xq -v ON_ERROR_STOP=1 -U meshcore -d "$owner_db" \
  <<< "ALTER ROLE meshcore_owner PASSWORD '$owner_password'" >/dev/null
redis_url="redis://redis:6379"

docker run --rm \
  --network "$network_name" \
  -e "DATABASE_URL=$database_url" \
  -e "POSTGRES_PASSWORD=$restore_password" \
  -e DATABASE_STATEMENT_TIMEOUT_MS=0 \
  -e MIGRATION_016_PRIVATE_PREFIXES_APPROVAL=supersede-016-and-017-with-authoritative-privacy-and-026 \
  -e NODE_ENV=production \
  "$application_image" \
  node dist/tools/migrate.js >/dev/null

if [[ "$owner_db" != meshcore ]]; then
  cat "$project_dir/backend/src/db/owner-auth.sql" "$project_dir/backend/src/db/migrations/170_device_observers.sql" | \
    docker exec -i "$postgres_name" psql -Xq -v ON_ERROR_STOP=1 -U meshcore -d "$owner_db" \
      --single-transaction -f - >/dev/null
fi
docker exec -i "$postgres_name" psql -Xq -v ON_ERROR_STOP=1 -U meshcore -d "$owner_db" \
  < "$project_dir/scripts/lib/restore-owner-grants.sql" >/dev/null
docker run --rm --network "$network_name" -e "OWNER_DATABASE_URL=$owner_database_url" \
  -e "DATABASE_URL=$database_url" -v "$project_dir/scripts/lib/restore-owner-session.mjs:/app/restore-owner-session.mjs:ro" \
  "$application_image" node /app/restore-owner-session.mjs >/dev/null

docker run -d \
  --name "$backend_name" \
  --network "$network_name" \
  --network-alias backend \
  --read-only \
  --cap-drop ALL \
  --security-opt no-new-privileges:true \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  -v "$mosquitto_config_volume:/mosquitto/config:ro" \
  -e "DATABASE_URL=$database_url" \
  -e "POSTGRES_PASSWORD=$restore_password" \
  -e "OWNER_DATABASE_URL=$owner_database_url" \
  -e "REDIS_URL=$redis_url" \
  -e "REDIS_PASSWORD=$restore_password" \
  -e "JWT_SECRET=$restore_jwt" \
  -e "OWNER_COOKIE_SECRET=$restore_jwt" \
  -e "OPERATOR_SITE_TOKEN=$restore_jwt" \
  -e MQTT_INGEST_ENABLED=false \
  -e DATABASE_SKIP_SCHEMA_INIT=true \
  -e OWNER_AUTHORIZATION_MODE=shadow \
  -e OWNER_ACL_MODE=shadow \
  -e MOSQUITTO_ACL_PATH=/mosquitto/config/acl \
  -e NODE_ENV=production \
  "$application_image" >/dev/null
backend_ready="false"
for _ in $(seq 1 120); do
  if docker exec "$backend_name" wget -qO- http://127.0.0.1:3000/readyz \
    2>/dev/null | jq -e '.status == "ready"' >/dev/null 2>&1; then
    backend_ready="true"
    break
  fi
  if [ "$(docker inspect "$backend_name" --format '{{.State.Running}}')" != "true" ]; then
    break
  fi
  sleep 0.5
done
if [ "$backend_ready" != "true" ]; then
  echo "restored backend did not become ready" >&2
  docker logs "$backend_name" >&2 || true
  exit 75
fi
docker exec "$backend_name" wget -qO- 'http://127.0.0.1:3000/api/stats?network=ukmesh' \
  | jq -e '.totalNodes >= 0' >/dev/null

owner_lookup_count="$(
  docker exec "$postgres_name" psql -U meshcore -d "$owner_db" -Atc \
    'SELECT COUNT(*) FROM core.owner_accounts oa LEFT JOIN core.owner_account_nodes oan ON oan.mqtt_username = oa.mqtt_username'
)"
case "$owner_lookup_count" in
  ''|*[!0-9]*) echo "owner lookup verification failed" >&2; exit 65 ;;
esac

source "$project_dir/scripts/lib/analytics-snapshot.sh"
baseline_sql="$project_dir/scripts/lib/analytics-baseline.sql"
if [[ "$dev_drill" == true ]]; then
  baseline_sql="$project_dir/scripts/storage/dev-analytics.sql"
  companion_datasets='["ukmesh_dev"]'
  read_analytics_baseline "$postgres_name" meshcore "$owner_db" "$project_dir/scripts/storage/dev-owner.sql" \
    | jq -c | cmp "$payload_dir/dev-owner-baseline.json" -
fi
integrity_json="$(read_analytics_baseline "$postgres_name" meshcore meshcore "$baseline_sql")"
if ! jq -e --argjson actual "$integrity_json" '.analytics_baseline == $actual' "$manifest_path" >/dev/null; then
  echo "Restored analytics differ from the logical baseline in the backup manifest" >&2
  exit 65
fi

schema_version="$(
  docker exec "$postgres_name" psql -U meshcore -d meshcore -Atc \
    "SELECT COALESCE(MAX(((regexp_match(name, '^([0-9]+)_'))[1])::int), 0) FROM schema_migrations"
)"

restore_verified_epoch="$(date +%s)"
restore_verified_at="$(date -u -d "@$restore_verified_epoch" +%Y-%m-%dT%H:%M:%S.000Z)"
restore_duration_seconds="$((restore_verified_epoch - restore_started_epoch))"
backup_completed_epoch="$(date -d "$backup_completed_at" +%s)"
recovery_point_age_seconds="$((restore_verified_epoch - backup_completed_epoch))"
receipt_id="restore-$(date -u +%Y%m%dT%H%M%SZ)-${backup_id#backup-}"
mkdir -p "$receipt_dir"
chmod 0700 "$receipt_dir"
receipt_partial="$receipt_dir/latest.json.partial"
signature_partial="$receipt_dir/latest.json.sig.partial"

jq -n \
  --arg receipt_id "$receipt_id" \
  --arg backup_id "$backup_id" \
  --arg backup_completed_at "$backup_completed_at" \
  --arg restore_started_at "$restore_started_at" \
  --arg restore_verified_at "$restore_verified_at" \
  --arg archive_sha256 "$actual_archive_sha" \
  --arg archive_origin "${RESTORE_ARCHIVE_ORIGIN:-local}" \
  --arg source_revision "$source_revision" \
  --arg application_source_revision "$application_source_revision" \
  --arg application_image_id "$application_image_id" \
  --arg verify_key_sha256 "sha256:$restore_verify_key_sha256" \
  --argjson restore_duration_seconds "$restore_duration_seconds" \
  --argjson recovery_point_age_seconds "$recovery_point_age_seconds" \
  --argjson companions "$companion_datasets" \
  --argjson schema_version "$schema_version" \
  --argjson integrity "$integrity_json" \
  --argjson owner_lookup_count "$owner_lookup_count" \
  --argjson timescale_restore "$(jq -s . "$timescale_evidence")" \
  '{
    format: "meshcore-restore-receipt-v1",
    receipt_id: $receipt_id,
    backup_id: $backup_id,
    backup_completed_at: $backup_completed_at,
    restore_started_at: $restore_started_at,
    restore_verified_at: $restore_verified_at,
    restore_duration_seconds: $restore_duration_seconds,
    recovery_point_age_seconds: $recovery_point_age_seconds,
    archive_sha256: $archive_sha256,
    archive_origin: $archive_origin,
    source_revision: $source_revision,
    application_source_revision: $application_source_revision,
    application_image_id: $application_image_id,
    verify_key_sha256: $verify_key_sha256,
    schema_version: $schema_version,
    datasets: (["analytics", "owner_auth", "mosquitto", "redis", "configuration", "infra_configuration", "health_check"] + $companions),
    evidence: {
      integrity: $integrity,
      owner_lookup_count: $owner_lookup_count,
      timescale_restore: $timescale_restore
    },
    checks: {
      mqtt_round_trip: "passed",
      migrations: "passed",
      integrity: "passed",
      timescale_restore: "passed",
      owner_lookup: "passed",
      owner_session_revocation: "passed",
      health_check: "passed",
      readiness: "passed"
    },
    status: "verified"
  }' >"$receipt_partial"
openssl dgst -sha256 -sign "$restore_signing_key" \
  -out "$signature_partial" "$receipt_partial"
openssl dgst -sha256 -verify "$restore_verify_key" \
  -signature "$signature_partial" "$receipt_partial" >/dev/null

mkdir -p "$previous_receipt_dir"
for receipt_name in latest.json latest.json.sig; do
  if [ -f "$receipt_dir/$receipt_name" ]; then
    cp -p "$receipt_dir/$receipt_name" "$previous_receipt_dir/$receipt_name"
  fi
done
receipt_publish_started="true"
mv "$signature_partial" "$receipt_dir/latest.json.sig"
mv "$receipt_partial" "$receipt_dir/latest.json"
sync "$receipt_dir/latest.json" "$receipt_dir/latest.json.sig"
receipt_publish_complete="true"

if [ -e "$receipt_dir/verify.pem" ]; then
  echo "warning: $receipt_dir/verify.pem is a retired co-located trust anchor;" \
    "it is no longer published or refreshed and must not verify receipts." >&2
fi

echo "Isolated restore drill passed:"
jq -n \
  --arg backup_id "$backup_id" \
  --arg receipt "$receipt_dir/latest.json" \
  --argjson rpo_seconds "$recovery_point_age_seconds" \
  --argjson rto_seconds "$restore_duration_seconds" \
  '{backup_id: $backup_id, restore_receipt: $receipt, demonstrated_rpo_seconds: $rpo_seconds, demonstrated_rto_seconds: $rto_seconds}'
