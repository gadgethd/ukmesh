#!/usr/bin/env bash
# A destructive replay confined to a new cluster on an internal network.
# Only the installed Dev image IDs are read from the application containers.
set -euo pipefail
umask 077
export DOCKER_HOST=unix:///var/run/docker.sock LC_ALL=C
unset DOCKER_CONTEXT
here=$(cd -- "$(dirname -- "$0")" && pwd)
snapshot=${1:?expected a verified post-switch Dev database snapshot}
[[ $# == 2 && "$2" == --approve=isolated-observer-replay ]] || {
  echo 'Expected --approve=isolated-observer-replay' >&2; exit 64;
}
n=${TEST_STORAGE_OBSERVATIONS:-62000}
rate=${TEST_STORAGE_RATE:-62}
mixed=${TEST_STORAGE_MIXED:-0}
archive=${TEST_STORAGE_ARCHIVE:-0}
scale=${TEST_STORAGE_OBSERVER_SCALE:-1}
audit_at=${TEST_STORAGE_AUDIT_AT:-}
reference=${TEST_STORAGE_AUDIT_REFERENCE:-/dev/null}
reference_required=false
[[ $mixed == 0 || $mixed == 1 ]]
[[ $archive == 0 || $archive == 1 ]]
[[ $scale == 1 || $scale == 10 ]]
[[ -z $audit_at || $audit_at =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3})?Z$ ]]
if [[ $reference != /dev/null ]]; then
  [[ -n $audit_at && -f $reference ]]
  reference_required=true
  jq -se 'length==1 and (.[0].window|length)==2 and (.[0].results|type)=="object"' \
    "$reference" >/dev/null || { echo 'Expected a migration comparison report' >&2; exit 64; }
fi
[[ $n =~ ^[1-9][0-9]{1,5}$ && $rate =~ ^[1-9][0-9]{0,2}$ ]]
(( n%(62*scale)==0 && n<=620000 && rate<=500 ))
if (( archive )); then
  (( n>=600*rate && n<=3600*rate )) || { echo 'Archive tests require 10 to 60 minutes of traffic' >&2; exit 64; }
fi
source "$here/isolated-restore.sh"
image=$(service_image ukmesh-full-mqtt-ingest-1 ukmesh-full mqtt-ingest)
link_image=$(service_image ukmesh-full-link-worker-1 ukmesh-full link-worker)
redis_image=$(service_image ukmesh-sample-redis ukmesh-sample redis)
broker_image=$(service_image ukmesh-sample-mqtt ukmesh-sample mqtt)
[[ $image == "$(service_image ukmesh-full-backend-1 ukmesh-full backend)" ]]
start_storage_restore observers "${MIN_FREE_GB:-10}"
[[ $(sql -c "SELECT count(*) FROM packet_store.cutover") == 1 ]]
[[ $(sql -c "SELECT relkind FROM pg_class WHERE oid='mesh.packets'::regclass") == v ]]
function packet_bytes() {
  sql -c "SELECT public.hypertable_size('packet_store.packets')
    + pg_total_relation_size('packet_store.bodies')
    + pg_total_relation_size('packet_store.nodes')
    + pg_total_relation_size('packet_store.topics')
    + pg_total_relation_size('packet_store.hash_aliases')"
}
bytes_before=$(packet_bytes)
POSTGRES_PASSWORD=$(openssl rand -hex 32)
REDIS_PASSWORD=$(openssl rand -hex 32)
JWT_SECRET=$(openssl rand -hex 32)
OWNER_COOKIE_SECRET=$(openssl rand -hex 32)
OPERATOR_SITE_TOKEN=$(openssl rand -hex 32)
export REDIS_PASSWORD JWT_SECRET OWNER_COOKIE_SECRET OPERATOR_SITE_TOKEN
docker exec -i -e POSTGRES_PASSWORD "$db" psql -Xq -v ON_ERROR_STOP=1 -U meshcore -d "$name" <<'SQL'
\getenv newpassword POSTGRES_PASSWORD
ALTER ROLE meshcore_api LOGIN PASSWORD :'newpassword';
ALTER ROLE meshcore_ingest LOGIN PASSWORD :'newpassword';
ALTER ROLE meshcore_worker LOGIN PASSWORD :'newpassword';
ALTER ROLE meshcore_owner LOGIN PASSWORD :'newpassword';
SQL
export MESHCORE_HTTP_DATABASE_URL="postgresql://meshcore_api:$POSTGRES_PASSWORD@db:5432/$name"
export MESHCORE_INGEST_DATABASE_URL="postgresql://meshcore_ingest:$POSTGRES_PASSWORD@db:5432/$name"
export MESHCORE_WORKER_DATABASE_URL="postgresql://meshcore_worker:$POSTGRES_PASSWORD@db:5432/$name"
export DATABASE_URL="$MESHCORE_INGEST_DATABASE_URL"
export OWNER_DATABASE_URL="postgresql://meshcore_owner:$POSTGRES_PASSWORD@db:5432/${name}_owner"
export REDIS_URL="redis://:$REDIS_PASSWORD@redis:6379/0"
start_service --network-alias redis --memory=200m -e REDIS_PASSWORD "$redis_image" \
  sh -c 'exec redis-server --requirepass "$REDIS_PASSWORD" --save "" --maxmemory 144mb --maxmemory-policy noeviction'
redis=${containers[-1]}
function queue_info() {
  docker exec "$redis" sh -ec 'export REDISCLI_AUTH="$REDIS_PASSWORD"; exec redis-cli --raw "$@"' sh "$@"
}
# Only the isolated database and Redis are reachable. No external bot or
# shared terrain cache. Wait for a worker before admitting any observation.
DATABASE_URL="$MESHCORE_WORKER_DATABASE_URL" start_service --read-only --cap-drop ALL \
  --security-opt no-new-privileges:true --memory=500m --memory-swap=640m \
  --tmpfs /tmp:rw,noexec,nosuid,size=32m --tmpfs /data/srtm:rw,noexec,nosuid,size=32m \
  -e REDIS_URL -e REDIS_PASSWORD -e WORKER_MODE=link -e NUM_WORKERS=1 -e SRTM_DIR=/data/srtm \
  -e DATABASE_APPLICATION_NAME=meshcore-link-worker -e DATABASE_POOL_MAX=2 \
  -e DATABASE_URL "$link_image"
worker=${containers[-1]}
for i in {1..90}; do
  if [[ $(queue_info EXISTS meshcore:link:v3:worker_heartbeat) == 1 ]]; then break; fi
  if (( i == 90 )) || [[ $(docker inspect -f '{{.State.Running}}' "$worker") != true ]]; then
    echo 'Isolated link worker startup failed' >&2; exit 75
  fi
  sleep 1
done
start_service --network-alias mosquitto --memory=100m \
  -v "$here/../local-sample/mosquitto-test.conf:/mosquitto/config/mosquitto.conf:ro" "$broker_image"
broker=${containers[-1]}
echo 'user fixture' > "$tmp/acl"
chmod 0644 "$tmp/acl"
start_service --read-only --cap-drop ALL --security-opt no-new-privileges:true --memory=512m --memory-swap=620m \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m -v "$tmp/acl:/mosquitto/config/acl:ro" \
  -e DATABASE_URL -e MESHCORE_HTTP_DATABASE_URL -e MESHCORE_WORKER_DATABASE_URL -e MESHCORE_INGEST_DATABASE_URL \
  -e OWNER_DATABASE_URL -e POSTGRES_PASSWORD -e REDIS_URL -e REDIS_PASSWORD -e JWT_SECRET -e OWNER_COOKIE_SECRET \
  -e OPERATOR_SITE_TOKEN -e UKMESH_RUNTIME_ROLE=ingest -e MQTT_INGEST_MODE=durable -e MQTT_INGEST_ENABLED=true \
  -e PORT=3000 -e DATABASE_POOL_MAX=2 -e LINK_QUEUE_V3_PRODUCER_ENABLED=1 \
  -e MQTT_INGEST_CONNECTIONS=1 -e MQTT_INGEST_QUEUE_MAX=1000 \
  -e MQTT_INGEST_FLUSH_MS=0 -e MQTT_CLIENT_ID=storage-qualification -e MQTT_BROKER_URL=ws://mosquitto:9001 \
  -e MQTT_DELIVERY_PROBE_TOPIC_PREFIX=ukmesh-local-control -e MQTT_BROKER_BACKLOG_MONITOR=true \
  -e DATABASE_SKIP_SCHEMA_INIT=true -e OWNER_AUTHORIZATION_MODE=shadow -e OWNER_ACL_MODE=shadow \
  -e MOSQUITTO_ACL_PATH=/mosquitto/config/acl -e NODE_ENV=production "$image"
ingest=${containers[-1]}
function connected() {
  docker exec "$ingest" wget -qO- http://127.0.0.1:3000/readyz 2>/dev/null |
    jq -e '.status=="ready" and .checks.mqtt.state=="connected" and .checks.mqtt.deliveryStalled!=true' >/dev/null
}
for i in {1..60}; do
  if connected; then break; fi
  if (( i == 60 )); then echo 'Isolated intake startup failed' >&2; exit 75; fi
  sleep 1
done
hwm=$(sql -c "SELECT coalesce(max(seq),0) FROM mesh.ingest_observation_ledger")
[[ $hwm =~ ^[0-9]+$ ]]
links_before=$(sql -c "SELECT count(*) FROM ops.link_job_commits WHERE job_type='observe'")
[[ $links_before =~ ^[0-9]+$ ]]
echo "Durable ingest ready on $image with link worker $link_image"
if (( archive )); then
  old_rows=$(( ((n+rate*60-1)/(rate*60)+1)*5000 ))
  sql -v prepare=true -v old_rows="$old_rows" < "$here/observer-archive.sql"
fi
if [[ -n $audit_at ]]; then
  # Aim for the middle of the run so that the audit sees a populated hot
  # chunk. Validate both timestamps against actual publication afterwards.
  audit_delay=$(( n / (rate*2) ))
  if (( audit_delay < 10 )); then audit_delay=10; fi
  MESHCORE_MIGRATE_DATABASE_URL="$audit_url" start_service --read-only --cap-drop ALL \
    --security-opt no-new-privileges:true --memory=320m --memory-swap=480m \
    -e MESHCORE_MIGRATE_DATABASE_URL -e PGOPTIONS='-c default_transaction_read_only=on' \
    --entrypoint sh "$image" -ec 'sleep "$1"; shift; exec node dist/tools/storageAudit.js "$@"' \
    storage-audit "$audit_delay" "--at=$audit_at" --queries-only
  audit=${containers[-1]}
fi
docker run --rm --network "container:$broker" -i --memory=220m --read-only --cap-drop ALL \
  --security-opt no-new-privileges:true -e UKMESH_STORAGE_TEST=isolated-observer-replay \
  -e TEST_STORAGE_OBSERVATIONS="$n" -e TEST_STORAGE_RATE="$rate" -e TEST_STORAGE_MIXED="$mixed" \
  -e TEST_STORAGE_OBSERVER_SCALE="$scale" \
  "$image" node - < "$here/observer-load.cjs" |tee "$tmp/publications.jsonl"
tail -n1 "$tmp/publications.jsonl" > "$tmp/summary.json"
started=$(jq -er .started "$tmp/summary.json")
[[ $started =~ ^[0-9]{13}$ ]]
for i in {1..150}; do
  count=$(sql -c "SELECT count(*) FROM mesh.ingest_observation_ledger WHERE seq>$hwm")
  if (( count >= n )); then
    committed=$(sql -c "SELECT count(*) FROM ops.link_job_commits WHERE job_type='observe'")
    if (( committed - links_before >= (n+9)/10 )); then
      if (( !mixed )); then break; fi
      statuses=$(sql -c "SELECT count(*) FROM core.node_status_samples
        WHERE time>=timestamptz 'epoch'+$started*interval '1 millisecond'")
      if (( statuses >= n )); then break; fi
    fi
  fi
  sleep 1
done
end_ms=$(date -u +%s%3N)
elapsed=$((end_ms - started))
connected
[[ $(docker inspect -f '{{.State.Running}}:{{.RestartCount}}' "$worker") == true:0 ]]
[[ $(queue_info EXISTS meshcore:link:v3:worker_heartbeat) == 1 ]]
docker exec "$ingest" wget -qO- http://127.0.0.1:9091/metrics |
  grep -E '^meshcore_mqtt_(broker_store\{|delivery_probe_healthy |ingest_outcomes_total\{)' |
  tee "$tmp/intake-metrics.txt"
# Very short fixture runs can complete before the broker's first statistics
# interval. For a sustained test require explicit evidence of zero drops.
if (( elapsed >= 30000 )); then
  grep -qx 'meshcore_mqtt_broker_store{kind="dropped"} 0' "$tmp/intake-metrics.txt"
  grep -qx 'meshcore_mqtt_delivery_probe_healthy 1' "$tmp/intake-metrics.txt"
fi
docker stop -t 45 "$ingest" >/dev/null
[[ $(docker inspect -f '{{.State.ExitCode}}:{{.RestartCount}}' "$ingest") == 0:0 ]]
if (( archive )); then
  sql -v prepare=false < "$here/observer-archive.sql" | tee "$tmp/archive.json"
  jq -e --argjson expected "$old_rows" '
    .aged==$expected and .archived>0 and .archived==.successes*5000 and .failures==0 and
    .historyMatches and .guardsMatch and .socketFloorValid and
    (.archived*60/.seconds)>=(4382650/(23*60))' "$tmp/archive.json" >/dev/null
fi
if [[ -n $audit_at ]]; then
  [[ $(timeout 60 docker wait "$audit") == 0 ]] || { echo 'Historical query audit failed' >&2; exit 1; }
  docker logs "$audit" > "$tmp/audit.json"
  reading=$(date -u --date="$(jq -er .recordedAt "$tmp/audit.json")" +%s%3N)
  finished=$(date -u --date="$(docker inspect -f '{{.State.FinishedAt}}' "$audit")" +%s%3N)
  ended=$(jq -er .ended "$tmp/summary.json")
  (( started < reading && reading < finished && finished <= ended )) || {
    echo 'Historical queries must run entirely during publication. Extend the sample.' >&2; exit 1;
  }
  jq -ce --argjson ms "$((finished-reading))" --slurpfile reference "$reference" \
    --argjson required "$reference_required" '
    def original:
      if .=="privacy_worker" then "privacy_endpoint"
      elif .=="path_trend_daily" then "path_trend_raw"
      else . end;
    .workloads | select(
      (.probes|map(.name)|sort) == (["api_recent_packets","ml_networks","ml_training",
      "privacy_endpoint","privacy_worker","historical_paths","path_trend_raw","path_trend_daily"]|sort)
      and all(.probes[]; .count>0 and (.elapsedMs|length)==3)
      and ($required==false or (
        ($reference|length)==1 and $reference[0].window==[.start,.end]
        and all(.probes[]; $reference[0].results[.name|original]=={count,sha256})
      ))
    ) | {concurrentReadMs:$ms, referenceChecked:$required, start, end, savedDays, probes}' "$tmp/audit.json" || {
      echo 'Concurrent workload was incomplete or differed from the reference' >&2
      exit 1
    }
fi
sql -v start_seq="$hwm" -v started_ms="$started" < "$here/observer-proof.sql" > "$tmp/counts.json"
bytes_after=$(packet_bytes)
# Check the whole restore as well as the new arrivals. The maintenance CLI
# accepts only loopback, so run in this disposable database's namespace.
MESHCORE_MIGRATE_DATABASE_URL="${audit_url/@db:/@127.0.0.1:}" \
  docker run --rm --network "container:$db" --read-only --cap-drop ALL \
    --security-opt no-new-privileges:true --memory=320m --memory-swap=480m \
    -e MESHCORE_MIGRATE_DATABASE_URL -e PGOPTIONS='-c default_transaction_read_only=on' \
    "$image" node dist/tools/packetStore.js verify > "$tmp/references.json"
jq -e --argjson n "$n" --slurpfile source "$snapshot/analytics.json" \
  '.active and .referencesChecked==($source[0].packets+$n)' "$tmp/references.json" >/dev/null
jq -n --slurpfile counts "$tmp/counts.json" --slurpfile published "$tmp/summary.json" \
  --slurpfile verified "$tmp/references.json" \
  --argjson scale "$scale" --argjson before "$bytes_before" --argjson after "$bytes_after" \
  --argjson n "$n" --argjson ms "$elapsed" --argjson mixed "$mixed" '
  $counts[0] as $c | $published[0] as $p | {
    counts:$c, duplicateRetries:$p.extra, statusRetries:$p.statusRetries,
    referencesChecked:$verified[0].referencesChecked,
    packetBytesBefore:$before, packetBytesAfter:$after, packetGrowthBytes:($after-$before),
    elapsedMs:$ms, rate:($n*1000/$ms), target:(4382650/(23*3600)),
    matches:($p.sent==$n and $p.extra>0 and $p.digest==$c.digest and
      $p.statuses==$n*$mixed and $p.statusRetries==$p.extra*$mixed and
      $c.statuses==$p.statuses and $c.statusDigest==$p.statusDigest and
      $c.ledger==$n and $c.guards==$n and $c.packets==$n and $c.observations==$n and $c.frames==$n and
      $c.receivers==58*$scale and $c.uids==$n*5/(62*$scale) and $c.hashes==$c.uids and
      $c.physical==$n and $c.matched==$n and $c.referenced==$n and $c.resolved==$n and
      $c.packed==$n and $c.bodies==$c.uids and
      $c.expectedPaths==($n/10|ceil) and $c.paths==$c.expectedPaths and $c.facts==$c.expectedPaths and
      $c.links==$c.expectedPaths)
  }' |tee "$tmp/result.json"
jq -e '.matches and .rate>=.target' "$tmp/result.json" >/dev/null
