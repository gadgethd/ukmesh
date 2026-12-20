#!/usr/bin/env bash
# The caller owns the encrypted payload, protected staging and scratch DB.
capture_companions() {
  local project=$1 payload=$2 stage=$3 core beacon data config db role native projection layout
  local projection_db projection_role native_id projection_id
  core=$(docker ps -aq --filter "label=com.docker.compose.project=$project" --filter label=com.docker.compose.service=corescope-public-ingestor)
  beacon=$(docker ps -aq --filter "label=com.docker.compose.project=$project" --filter label=com.docker.compose.service=beacon-public)
  if [[ -z "$core" && -z "$beacon" && ${BACKUP_REQUIRE_COMPANIONS:-false} == false ]]; then return; fi
  [[ -n "$core" && -n "$beacon" && "$core" != *$'\n'* && "$beacon" != *$'\n'* ]] || {
    echo 'Cannot identify both companion stores' >&2; return 1;
  }
  data=$(docker inspect "$core" | jq -er '.[0].Mounts | map(select(.Destination == "/data" and .Type == "bind")) | select(length == 1) | .[0].Source')
  config=$(docker inspect "$core" | jq -er '.[0].Mounts | map(select(.Destination == "/config/config.json" and .Type == "bind" and .RW == false)) | select(length == 1) | .[0].Source')
  python3 "$script_dir/lib/core-projection-backup.py" capture "$data" "$config" "$payload/corescope-projection.tgz"
  db=${BACKUP_BEACON_POSTGRES_CONTAINER:?Set the container holding the Beacon databases}
  role=${BACKUP_BEACON_POSTGRES_USER:?Set the protected Beacon backup role}
  projection_db=${BACKUP_BEACON_PROJECTION_CONTAINER:-$db}
  projection_role=${BACKUP_BEACON_PROJECTION_USER:-$role}
  native_id=$(docker inspect --type container --format '{{.Id}}' "$db")
  projection_id=$(docker inspect --type container --format '{{.Id}}' "$projection_db")
  native=${BACKUP_BEACON_DATABASE:?Set the native Beacon database}
  projection=$(docker inspect "$beacon" | jq -er '.[0].Config.Env | map(select(startswith("BEACON_PUBLIC_PROJECTION_DATABASE="))) | select(length == 1) | .[0] | ltrimstr("BEACON_PUBLIC_PROJECTION_DATABASE=") | select(length > 0)')
  [[ "$role" =~ ^[a-zA-Z_][a-zA-Z0-9_-]*$ && "$projection_role" =~ ^[a-zA-Z_][a-zA-Z0-9_-]*$ && "$native" =~ ^[a-zA-Z_][a-zA-Z0-9_-]*$ && "$projection" =~ ^[a-zA-Z_][a-zA-Z0-9_-]*$ ]] || return 1
  local layouts=(native projection)
  if [[ "$native_id" == "$projection_id" && "$native" == "$projection" ]]; then layouts=(combined); fi
  for layout in "${layouts[@]}"; do
    local database=$native instance=$native_id account=$role
    if [[ "$layout" == projection ]]; then
      database=$projection
      instance=$projection_id
      account=$projection_role
    fi
    python3 "$script_dir/lib/beacon-baseline.py" "$layout" > "$stage/beacon-$layout.sql"
    dump_postgres_snapshot "$instance" "$account" "$database" "$stage/beacon-$layout.sql" \
      "$payload/beacon-$layout.dump" "$payload/beacon-$layout-baseline.json" \
      'select(type == "object" and length > 0 and all(.[]; (.rows|type) == "number" and (.sample_sha256|length) == 64))'
  done
  printf '%s\n' "${layouts[@]}" | jq -R . | jq -s . > "$payload/companion-layout.json"
}

restore_companions() {
  local container=$1 user=$2 payload=$3 stage=$4 layout database
  local layouts
  layouts=$(jq -er 'if . == ["combined"] or . == ["native","projection"] then join(" ") else error("unknown layout") end' "$payload/companion-layout.json")
  python3 "$script_dir/lib/core-projection-backup.py" restore "$payload/corescope-projection.tgz" "$stage/core-restored"
  for layout in $layouts; do
    database="restore_beacon_$layout"
    docker exec "$container" createdb -U "$user" "$database"
    if [[ ${5:-} == restore_database ]]; then
      # Use the drill's Timescale pre/post hooks for extension-bearing dumps.
      restore_database "$database" "$payload/beacon-$layout.dump"
    elif ! docker exec -i "$container" pg_restore -U "$user" -d "$database" --exit-on-error --no-owner --no-acl \
      < "$payload/beacon-$layout.dump" > "$stage/beacon-$layout-restore.log" 2>&1; then
      echo 'Beacon scratch restore failed' >&2; return 1
    fi
    python3 "$script_dir/lib/beacon-baseline.py" "$layout" > "$stage/beacon-$layout.sql"
    read_analytics_baseline "$container" "$user" "$database" "$stage/beacon-$layout.sql" \
      | jq -e --slurpfile expected "$payload/beacon-$layout-baseline.json" '. == $expected[0]' >/dev/null
  done
}
