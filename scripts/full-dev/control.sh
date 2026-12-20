#!/usr/bin/env bash
set -euo pipefail
export DOCKER_HOST=unix:///var/run/docker.sock
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)

# Acquire the target lease before the independent controller lock. The live
# owner frame and inherited FD are verified on every shell re-entry.
entry_env=(env -i PATH="$PATH" HOME="$HOME" LANG=C.UTF-8)
for entry_key in UKMESH_TARGET_LEASE_FD UKMESH_TARGET_ENTRY; do
  [[ ! -v $entry_key ]] || entry_env+=("$entry_key=${!entry_key}")
done
if "${entry_env[@]}" python3 "$repo/scripts/full-dev/qualification/target_entry.py" verify "$repo/scripts/full-dev/control.sh" "$@"; then :; else
  entry_status=$?
  [[ $entry_status == 1 ]] || exit "$entry_status"
  exec "${entry_env[@]}" python3 "$repo/scripts/full-dev/qualification/target_entry.py" run "$repo/scripts/full-dev/control.sh" "$@"
fi
cd "$repo"
source "$repo/scripts/full-dev/runtime.sh"
sample_compose=(docker compose --project-name ukmesh-sample --env-file /dev/null \
  -f "$repo/scripts/local-sample/compose.yml")
source "$repo/scripts/lib/owned-processes.sh"
state="$repo/plans/lean-runtime/runtime"
mkdir -p "$state"
chmod 700 "$repo/plans/lean-runtime" "$state"
action=${1:-start}
service=${2:-}

backend_image_supports_split() {
  [[ $(docker image inspect --format '{{index .Config.Labels "org.ukmesh.runtime-layout"}}' "$BACKEND_IMAGE") == split-v1 ]]
}

legacy_backend_id() {
  local id roles
  id=$("${compose[@]}" ps --status running -q backend) || return
  [[ -n $id ]] || return 0
  roles=$(docker inspect --format '{{index .Config.Labels "org.ukmesh.runtime-layout"}}{{range .Config.Env}}{{if eq . "UKMESH_RUNTIME_ROLE=api"}} api{{end}}{{end}}' "$id") || return
  if [[ $roles != 'split-v1 api' ]]; then printf '%s\n' "$id"; fi
}

case "$action" in
  start|build|status|stop|logs|restart|hot|config) ;;
  *) echo "Unknown full-stack action: $action" >&2; exit 2 ;;
esac
if [[ -n $service && $action != hot ]]; then
  "${compose[@]}" config --services | grep -Fx -- "$service" > /dev/null || { echo "Unknown service: $service" >&2; exit 2; }
fi
case "$action" in
  status) "${compose[@]}" ps -a; exit ;;
  logs) "${compose[@]}" logs --tail 100 ${service:+"$service"}; exit ;;
  config) "${compose[@]}" config --quiet; exit ;;
  stop)
    "${compose[@]}" stop
    bash "$repo/scripts/dev-stack.sh" stop
    exit ;;
  restart)
    [[ -n $service ]] || { echo 'restart requires a service name' >&2; exit 2; }
    python3 "$repo/scripts/full-dev/qualification/target_entry.py" guard main restart "$service"
    if [[ $service == backend || $service == mqtt-ingest ]]; then
      backend_image_supports_split || { echo 'Build the split backend image with scripts/dev-all.sh build first.' >&2; exit 1; }
    fi
    if [[ $service == mqtt-ingest ]]; then
      legacy=$(legacy_backend_id)
      if [[ -n $legacy ]]; then
        echo 'Recreate backend before mqtt-ingest so the old combined process releases its MQTT session.' >&2
        exit 1
      fi
      if [[ -f $repo/plans/dev-stack/backend.pid ]] && owned_process_matches \
        "$(cat "$repo/plans/dev-stack/backend.pid")" "$repo/backend/dist/index.js"; then
        echo 'Use scripts/dev-all.sh start to retire the standalone backend before starting mqtt-ingest.' >&2
        exit 1
      fi
    fi
    python3 "$repo/scripts/full-dev/wiring.py"
    refresh_wiring_revisions
    "${compose[@]}" up -d --no-deps --force-recreate "$service"; exit ;;
esac

prepare_wiring() {
  python3 "$repo/scripts/full-dev/wiring.py"
  refresh_wiring_revisions
}

build_sample_broker() {
  echo "Verifying sample MQTT broker image"
  python3 "$repo/scripts/full-dev/sample_broker_artifact.py" "${sample_compose[@]}" > "$state/build-sample-mqtt.log" 2>&1 || {
    tail -40 "$state/build-sample-mqtt.log" >&2; return 1;
  }
}

images_for_revision_check=("$BACKEND_IMAGE" "$APP_IMAGE" "$WEBSITE_IMAGE" "$WEBSITE_DEV_IMAGE" "$TAGGER_WORKER_IMAGE" "$RF_WORKER_IMAGE" "$HOPREACH_IMAGE" "$HEALTHCHECK_IMAGE" "$MOSQUITTO_RELOADER_IMAGE")

verify_image_revisions() {
  local source_revision image actual
  source_revision="$(git rev-parse HEAD)"
  for image in "${images_for_revision_check[@]}"; do
    actual="$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$image" 2>/dev/null || true)"
    if [[ -n $actual && $actual != "$source_revision" ]]; then
      echo "Image $image label $actual does not match checkout $source_revision; rebuild required." >&2
      return 1
    fi
  done
  return 0
}

build_images() {
  bash "$repo/scripts/healthcheck-source.sh" --verify >/dev/null
  prepare_wiring
  build_sample_broker
  for component in backend app-ukmesh website-ukmesh website-dev tagger-worker link-worker hopreach mesh-health-check mosquitto-reloader; do
    echo "Building $component (one image at a time)"
    "${compose_build[@]}" build "$component" > "$state/build-$component.log" 2>&1 || { tail -40 "$state/build-$component.log" >&2; return 1; }
  done
  verify_image_revisions
  git rev-parse HEAD > "$state/built-revision"
}

if [[ $action == build ]]; then build_images; exit; fi
if [[ $action == hot ]]; then
  [[ $service == ukmesh ]] || { echo 'hot supports ukmesh or beacon-web' >&2; exit 2; }
  "${compose[@]}" -f "$repo/scripts/full-dev/hot.yml" up -d --no-deps --force-recreate website-ukmesh
  exit
fi

prepare_wiring
if ! docker network inspect ukmesh-sample_default >/dev/null 2>&1; then
  if [[ -f $repo/plans/dev-stack/fixture-ready ]]; then bash "$repo/scripts/dev-stack.sh" start; else bash "$repo/scripts/dev-stack.sh" up; fi
fi
build_sample_broker
"${sample_compose[@]}" up -d --no-build --wait db redis mqtt
images_ready=true
for image in "${images_for_revision_check[@]}"; do
  docker image inspect "$image" >/dev/null 2>&1 || images_ready=false
done
if [[ $images_ready == true ]] && ! verify_image_revisions; then images_ready=false; fi
if [[ $images_ready != true ]]; then build_images; fi
if ! backend_image_supports_split || ! docker run --rm --network none --entrypoint test "$BACKEND_IMAGE" -r /app/dist/tools/prepareChartSnapshots.js; then
  "${compose_build[@]}" build backend
fi
backend_image_supports_split

python3 "$repo/scripts/full-dev/qualification/target_entry.py" guard main

# Schema owners run only in this bounded bootstrap step. Runtime containers
# below receive their role DSNs, including on a newly selected fixture.
"${compose[@]}" up -d --no-deps --force-recreate db-migrate > "$state/migrate.log" 2>&1 || { tail -30 "$state/migrate.log" >&2; exit 1; }
migration_wait=0
"${compose[@]}" wait db-migrate >> "$state/migrate.log" 2>&1 || migration_wait=$?
"${compose[@]}" logs --no-color db-migrate >> "$state/migrate.log" 2>&1
migration_container=$("${compose[@]}" ps -a -q db-migrate)
[[ -n $migration_container ]] || { echo 'Database migration container is missing' >&2; exit 1; }
migration_state=$(docker inspect --format '{{.State.Status}}:{{.State.ExitCode}}' "$migration_container")
[[ $migration_wait == 0 && $migration_state == exited:0 ]] || {
  tail -30 "$state/migrate.log" >&2
  echo 'Database migration job failed or did not complete' >&2; exit 1;
}
bash "$repo/scripts/full-dev/access.sh" "$UKMESH_DATABASE" "$OWNER_DATABASE" > "$state/access.log" 2>&1 || { tail -20 "$state/access.log" >&2; exit 1; }

# Retire only PIDs owned by the old fixture launcher, after images exist.
for service in frontend region-snapshot backend; do
  case "$service" in
    frontend) entry="$repo/frontend/node_modules/vite/bin/vite.js" ;;
    region-snapshot) entry="$repo/backend/dist/workers/region-snapshot.js" ;;
    backend) entry="$repo/backend/dist/index.js" ;;
  esac
  owned_stop_process "$repo/plans/dev-stack/$service.pid" "$entry" 100 0.1 "$service"
done
# Bootstrap the new ingest service only after the combined backend has drained
# and released the persistent broker identity. Already split services can start independently.
legacy=$(legacy_backend_id)
if [[ -n $legacy ]]; then "${compose[@]}" stop backend; fi
excluded='db-migrate|mesh-health-check-data-init|alert-bootstrap|link-backfill-worker|region-snapshot-worker|cloudflared'
restore_originals=false
if python3 "$repo/scripts/full-dev/qualification/target_entry.py" restoring-originals; then
  restore_originals=true
  excluded+='|prometheus|grafana'
else
  target_status=$?
  [[ $target_status == 1 ]] || exit "$target_status"
fi
mapfile -t resident_services < <("${compose[@]}" config --services | grep -Ev "^($excluded)$")
"${compose[@]}" up -d --no-build --wait --wait-timeout 240 "${resident_services[@]}"
# Ingress and privacy workers are live. Give cold release charts the first
# analytical slot before launching a new regional rebuild. An existing region
# worker keeps running and can yield at the next completed packet range.
chart_status=0
"${compose[@]}" run --rm --no-deps -T backend node dist/tools/prepareChartSnapshots.js || chart_status=$?
"${compose[@]}" up -d --wait --wait-timeout 240 --no-deps region-snapshot-worker
"${compose[@]}" up -d --no-deps link-backfill-worker
"${compose[@]}" wait link-backfill-worker
backfill_container=$("${compose[@]}" ps -a -q link-backfill-worker)
[[ -n $backfill_container ]] || { echo 'Link backfill container is missing' >&2; exit 1; }
backfill_state=$(docker inspect --format '{{.State.Status}}:{{.State.ExitCode}}' "$backfill_container")
[[ $backfill_state == exited:0 ]] || { echo 'Link backfill job failed or did not complete' >&2; exit 1; }
if (( chart_status != 0 )); then
  echo 'Public chart preparation failed' >&2
  exit "$chart_status"
fi
if [[ $restore_originals == true ]]; then
  if ! "${compose[@]}" up -d --no-build --wait --wait-timeout 120 prometheus grafana; then
    echo 'Original stores resumed. Monitoring readiness requires the separate inventory check.' >&2
  fi
fi
printf 'UKMesh http://127.0.0.1:5173\nDashboard http://127.0.0.1:3003\nHealth Check http://127.0.0.1:3090\nGrafana http://127.0.0.1:3010\n'
