#!/usr/bin/env bash
# Two database recovery point for the managed Dev layout. Redis, MQTT, host
# config and companion stores belong to the full, independent backup drill.
set -euo pipefail
umask 077
export LC_ALL=C DOCKER_HOST=unix:///var/run/docker.sock
unset DOCKER_CONTEXT
here="$(cd "$(dirname "$0")" && pwd)"
source "$here/../lib/analytics-snapshot.sh"
action=${1:?expected create, verify or restore}
dir=$(realpath -m "${2:?expected snapshot directory}")
keys=$(realpath "${DEV_STORAGE_KEYS:?separately provisioned Dev key directory required}")
[[ $keys != "$dir" && $keys != "$dir/"* && $dir != "$keys/"* ]]
[[ -f "$keys/verify.pem" ]]
work=$(mktemp -d)
trap 'rm -r -- "$work"' EXIT
source_db=ukmesh-sample-db

encrypt_dump() {
  local base=$1
  export DEV_STORAGE_CERT="$keys/encrypt.pem"
  split --bytes=33554432 --numeric-suffixes=0 --suffix-length=6 \
    --filter='openssl cms -encrypt -binary -aes-256-cbc -outform DER -out "${FILE}.cms" "$DEV_STORAGE_CERT"' \
    "$work/$base.dump" "$dir/$base-"
  sha256sum < "$work/$base.dump" | cut -d' ' -f1 > "$dir/$base.dump.sha256"
  rm -- "$work/$base.dump"
}

decrypt_dump() {
  local part
  for part in "$dir/$1-"??????.cms; do
    openssl cms -decrypt -binary -inform DER -in "$part" -recip "$keys/encrypt.pem" -inkey "$keys/decrypt.pem" || return 1
  done
}

verify_set() {
  (
    cd "$dir"
    openssl dgst -sha256 -verify "$keys/verify.pem" -signature SHA256SUMS.sig SHA256SUMS
    sha256sum --strict --check --quiet SHA256SUMS
    # Also reject any unsigned part accidentally left over from another set.
    printf '%s\n' analytics-??????.cms owner-??????.cms analytics.json owner.json analytics.dump.sha256 owner.dump.sha256 \
      | diff -u <(cut -c67- SHA256SUMS) -
  )
  for base in analytics owner; do
    actual=$(decrypt_dump "$base" | sha256sum)
    [[ ${actual%% *} == "$(cat "$dir/$base.dump.sha256")" ]] || { echo 'Decrypted dump differs' >&2; exit 1; }
  done
}

case "$action" in
  create)
    [[ $# == 2 && $(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$source_db") == ukmesh-sample ]]
    mkdir -m 0700 "$dir"
    dump_analytics_snapshot "$source_db" meshcore meshcore "$here/dev-analytics.sql" \
      "$work/analytics.dump" "$dir/analytics.json"
    encrypt_dump analytics
    dump_postgres_snapshot "$source_db" meshcore meshcore_owner_auth "$here/dev-owner.sql" \
      "$work/owner.dump" "$dir/owner.json" 'select(.accounts>=0 and .nodes>=0)'
    encrypt_dump owner
    (
      cd "$dir"
      sha256sum analytics-??????.cms owner-??????.cms analytics.json owner.json analytics.dump.sha256 owner.dump.sha256 > SHA256SUMS
      openssl dgst -sha256 -sign "$keys/sign.pem" -out SHA256SUMS.sig SHA256SUMS
      sync SHA256SUMS SHA256SUMS.sig
    )
    verify_set
    ;;
  verify)
    [[ $# == 2 ]]
    verify_set
    ;;
  restore)
    dest=${3:?expected isolated rehearsal container}
    name=${4:?expected fresh storage_restore_ database name}
    [[ $# == 4 && "$dest" =~ ^ukmesh-storage-rehearsal-[a-z0-9-]+$ && "$name" =~ ^storage_restore_[a-z0-9_]{1,30}$ ]]
    [[ $(docker inspect -f '{{.Name}}' "$dest") == "/$dest" ]]
    verify_set
    for base in analytics owner; do
      db=$name
      if [[ $base == owner ]]; then db=${name}_owner; fi
      docker exec "$dest" createdb -U meshcore "$db"
      docker exec "$dest" psql -XqAt -U meshcore -d "$db" -v ON_ERROR_STOP=1 \
        -c 'CREATE EXTENSION IF NOT EXISTS timescaledb; SELECT timescaledb_pre_restore()' > /dev/null
      decrypt_dump "$base" | docker exec -i "$dest" pg_restore -U meshcore -d "$db" --exit-on-error --no-owner
      docker exec "$dest" psql -XqAt -U meshcore -d "$db" -v ON_ERROR_STOP=1 \
        -c 'SELECT alter_job(job_id,scheduled=>false) FROM timescaledb_information.jobs; SELECT timescaledb_post_restore()' \
        -c 'ANALYZE' >/dev/null
      [[ $(docker exec "$dest" psql -XqAt -U meshcore -d "$db" -v ON_ERROR_STOP=1 \
          -c 'SELECT count(*) FROM timescaledb_information.jobs WHERE scheduled') == 0 ]]
      read_analytics_baseline "$dest" meshcore "$db" "$here/dev-$base.sql" | jq -c > "$work/$base.json"
      cmp "$dir/$base.json" "$work/$base.json"
      echo "Restored $db, baseline matches and jobs are paused"
    done
    ;;
  *) echo 'Expected create, verify or restore' >&2; exit 64 ;;
esac
