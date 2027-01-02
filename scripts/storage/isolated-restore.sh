#!/usr/bin/env bash
# Sourced only by the isolated rehearsal scripts. The supplied path identifies
# the encrypted input. Every writable service and database is newly created.
function service_image() {
  [[ "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}:{{index .Config.Labels "com.docker.compose.service"}}' "$1")" == "$2:$3" ]] || {
    echo "Unexpected Dev service $1" >&2; return 65;
  }
  docker inspect -f '{{.Image}}' "$1"
}

function cleanup() {
  if ((${#containers[@]})); then docker rm -fv "${containers[@]}" >/dev/null 2>&1 || true; fi
  if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null || true; fi
  rm -rf -- "$tmp"
}

function start_service() {
  local id
  id=$(docker run -d --network "$db" "$@")
  containers+=("$id")
}
function sql() {
  docker exec -i "$db" psql -XqAt -v ON_ERROR_STOP=1 -U meshcore -d "$name" "$@"
}

function start_storage_restore() {
  local task=$1 minimum=$2 docker_root free postgres_image i
  [[ $task == observers || $task == migration ]]
  postgres_image=$(service_image ukmesh-sample-db ukmesh-sample db)
  [[ $minimum =~ ^[1-9][0-9]{0,5}$ ]]
  docker_root=$(docker info -f '{{.DockerRootDir}}')
  free=$(df --output=avail -B1 "$docker_root" 2>/dev/null |tail -1 ||
         df --output=avail -B1 "$snapshot" |tail -1)
  (( free >= minimum*1024*1024*1024 )) || { echo 'Insufficient restore space' >&2; exit 1; }
  tmp=$(mktemp -d)
  db="ukmesh-storage-rehearsal-$task-$(openssl rand -hex 6)"
  name=storage_restore_$task
  network='' containers=()
  trap cleanup EXIT
  network=$(docker network create --internal "$db")
  [[ "$(docker network inspect -f '{{.Internal}}' "$network")" == true ]]
  POSTGRES_PASSWORD=$(openssl rand -hex 32)
  export POSTGRES_PASSWORD
  # Match docker-compose.postgres.yml. A parallel ChunkAppend over a
  # runtime time bound gave inconsistent counts on a fixed Dev snapshot.
  start_service --name "$db" --network-alias db --memory=1100m --memory-swap=1600m --shm-size=256m \
    -e POSTGRES_PASSWORD -e POSTGRES_DB=meshcore -e POSTGRES_USER=meshcore "$postgres_image" \
    postgres -c shared_buffers=128MB -c work_mem=4MB -c maintenance_work_mem=64MB \
    -c max_parallel_maintenance_workers=0 -c max_parallel_workers_per_gather=0 -c max_wal_size=1GB \
    -c jit=off -c timescaledb.max_background_workers=10 -c max_worker_processes=16 -c timescaledb.telemetry_level=off
  for i in {1..180}; do
    if docker exec "$db" pg_isready -q -h 127.0.0.1 -U meshcore -d meshcore; then break; fi
    if (( i == 180 )); then echo 'PostgreSQL startup failed' >&2; exit 75; fi
    sleep 1
  done
  # pg_dump excludes cluster roles. The Dev owner policy explicitly
  # revokes the monitoring role, which the application bootstrap omits.
  {
    cat "$here/../bootstrap-backend-roles.sql" "$here/../bootstrap-reader-roles.sql"
    echo 'CREATE ROLE meshcore_monitor NOLOGIN NOINHERIT;'
  } | docker exec -i "$db" psql -Xq -v ON_ERROR_STOP=1 -U meshcore -d meshcore >/dev/null
  "$here/dev-snapshot.sh" restore "$snapshot" "$db" "$name"
  [[ $(sql -c 'SHOW max_parallel_workers_per_gather') == 0 ]]
  [[ $(sql -c "SELECT count(*) FROM timescaledb_information.jobs WHERE scheduled") == 0 ]]
  # Keep the test cluster login separate from the four application roles.
  audit_url="postgresql://meshcore:$POSTGRES_PASSWORD@db:5432/$name"
}
