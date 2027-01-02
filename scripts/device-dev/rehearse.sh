#!/usr/bin/env bash
# All endpoints are allocated here. No shared Compose projects, env files,
# managed volumes, live firmware installs, credentials or device ports.
set -euo pipefail
if [[ ${1-} != --clean-fixture-environment ]]; then
  exec env -i PATH="$PATH" HOME="$HOME" LANG=C.UTF-8 LD_LIBRARY_PATH="${LD_LIBRARY_PATH-}" \
    PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH="${PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH-}" \
    GUIDED_EVIDENCE="${GUIDED_EVIDENCE-}" DEVICE_BACKEND_IMAGE="${DEVICE_BACKEND_IMAGE-}" \
    bash "$0" --clean-fixture-environment "${1-}"
fi
cd -- "$(dirname -- "$0")/../.."
umask 077
export DOCKER_HOST=unix:///var/run/docker.sock
postgres=timescale/timescaledb@sha256:22e8a5ae7aef121d1537afe946dd7cc5deeeb63ab36ce19849d671bd3b663509
redis=redis@sha256:8b81dd37ff027bec4e516d41acfbe9fe2460070dc6d4a4570a2ac5b9d59df065
broker=eclipse-mosquitto@sha256:75d6662dee52c947dc9dd9c29f1d8d7ffef78ddaf38001caa09755681e8bbc98

case "${2-}" in
  --public)
    export UKMESH_DEVICE_ENV=production UKMESH_DEVICE_ORIGIN=https://www.ukmesh.com
    export UKMESH_DEVICE_TEMPORARY=false MQTT_SELF_ENROLLMENT=false
    node -e 'const info=require("./frontend/dist/build-target.json"); if (!info.publicGuided || info.target!=="public-website") process.exit(1)'
    node scripts/device-dev/verify-setup.mjs frontend/dist/mcrs-firmware ;;
  '') node scripts/device-dev/verify-setup.mjs frontend/glass/guided-dist/mcrs-firmware ;;
  *) echo "Usage: bash $0 [--public]" >&2; exit 2 ;;
esac
for image in "$postgres" "$redis" "$broker" ${DEVICE_BACKEND_IMAGE:+"$DEVICE_BACKEND_IMAGE"}; do
  docker image inspect "$image" >/dev/null
done
lab="$(mktemp -d /tmp/ukmesh-rehearsal.XXXXXXXXXX)"
containers=()
net=
cleanup() {
  local container
  for container in "${containers[@]}"; do
    docker container rm --force --volumes "$container" >/dev/null || true
  done
  if [[ -n "$net" ]]; then docker network rm "$net" >/dev/null || true; fi
  rm -f -- "$lab"/relay/{gateway,connector,seal,passwd} "$lab/pg.env"
  rmdir -- "$lab/relay" "$lab" || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM
node scripts/device-dev/secrets.mjs "$lab/relay"
net="$(docker network create "${lab##*/}")"
start_service() {
  local port="$1" addr
  shift
  container="$(docker run --pull never --detach --network "$net" -p "127.0.0.1::$port" "$@")"
  containers+=("$container")
  addr="$(docker port "$container" "$port/tcp")"
  [[ "$addr" =~ ^127\.0\.0\.1:[0-9]+$ ]]
  local_addr="$addr"
}

pw="$(node -p "require('node:crypto').randomBytes(24).toString('hex')")"
printf 'POSTGRES_USER=meshcore\nPOSTGRES_DB=meshcore\nPOSTGRES_PASSWORD=%s\n' "$pw" >"$lab/pg.env"
start_service 5432 --env-file "$lab/pg.env" --tmpfs /var/lib/postgresql/data "$postgres"
pg_id="$container"
export TEST_DATABASE_URL="postgresql://meshcore:$pw@$local_addr/meshcore"
unset pw
export TEST_OWNER_DATABASE_URL="$TEST_DATABASE_URL" TEST_OWNER_ACL_DATABASE_URL="$TEST_DATABASE_URL"
export TEST_OWNER_LAST_HOP_DATABASE_URL="$TEST_DATABASE_URL"
start_service 6379 --tmpfs /data "$redis" redis-server --save '' --appendonly no
export TEST_REDIS_URL="redis://$local_addr"
start_service 1883 --user 1883:1883 --read-only --memory 64m --cpus .5 \
  -v "$PWD/mosquitto/device:/mosquitto/config:ro" -v "$lab/relay/passwd:/run/device/passwd:ro" \
  --entrypoint /usr/sbin/mosquitto "$broker" -c /mosquitto/config/mosquitto.conf
export UKMESH_DEVICE_RELAY="mqtt://$local_addr"
export UKMESH_DEVICE_GATEWAY_FILE="$lab/relay/gateway" UKMESH_DEVICE_CONNECTOR_FILE="$lab/relay/connector"
export UKMESH_DEVICE_SEAL_FILE="$lab/relay/seal"
for ((i=0; i<60; i++)); do
  if docker exec "$pg_id" pg_isready -h 127.0.0.1 -U meshcore >/dev/null; then break; fi
  sleep 1
done
docker exec "$pg_id" pg_isready -h 127.0.0.1 -U meshcore
(
  cd backend
  if [[ ${2-} == --public ]]; then
    node --import tsx --test --test-concurrency=1 src/device/{wire,qualification.integration}.test.ts
  else
    npm run test:owner-integration
    npm run test:owner-acl-integration
    npm run test:owner-last-hop-integration
    npm run test:device
  fi
  npm run test:device:journey
)
if [[ -n "$DEVICE_BACKEND_IMAGE" && ${2-} != --public ]]; then
  APP_IMAGE="$DEVICE_BACKEND_IMAGE" bash scripts/test-restore-owner-layouts.sh
  (cd backend && npm run test:device:relay)
fi
echo 'Disposable observer rehearsal passed.'
