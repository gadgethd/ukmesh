#!/usr/bin/env bash
# Prove the Mosquitto reloader works behind an init shim.
#
# Builds Dockerfile.mosquitto-reloader from this checkout, then runs an isolated
# Compose project (mosquitto with init: true + the reloader in its PID
# namespace) and asserts:
#   * PID 1 is docker-init, not the broker
#   * a publish denied by the ACL is not delivered before the reload
#   * the same publish is delivered after the reloader's SIGHUP (204)
#   * the broker process was not restarted
#
# Requires Docker with Compose v2. Leaves no containers, volumes or temp files.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TMP="$(mktemp -d)"
PROJECT="reloader-init-shim-$$"
IMAGE="meshcore-mosquitto-reloader:init-shim-$$"
NET="${PROJECT}_default"
MOSQ="${PROJECT}-mosquitto-1"
RELOADER="${PROJECT}-reloader-1"
BROKER_IMAGE=eclipse-mosquitto@sha256:9cfdd46ad59f3e3e5f592f6baf57ab23e1ad00605509d0f5c1e9b179c5314d87
HELPER_IMAGE=busybox@sha256:9532d8c39891ca2ecde4d30d7710e01fb739c87a8b9299685c63704296b16028
RELOAD_TOKEN=$(openssl rand -hex 20)
PUBLISH_PASSWORD=$(openssl rand -hex 16)
SUBSCRIBE_PASSWORD=$(openssl rand -hex 16)
PASS=0
FAIL=0

ok() { echo "PASS: $*"; PASS=$((PASS + 1)); }
bad() { echo "FAIL: $*"; FAIL=$((FAIL + 1)); }

cleanup() {
  docker compose -p "$PROJECT" -f "$TMP/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  docker image rm "$IMAGE" >/dev/null 2>&1 || true
  # config/ is chowned to the broker UID for the test, so remove it as root.
  docker run --rm -v "$TMP:/t" "$HELPER_IMAGE" rm -rf /t/build /t/config /t/log >/dev/null 2>&1 || true
  rm -rf "$TMP" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$TMP/build/docker" "$TMP/config" "$TMP/log"
cp "$REPO_ROOT/Dockerfile.mosquitto-reloader" "$TMP/build/Dockerfile"
cp "$REPO_ROOT/docker/mosquitto-reloader.py" "$TMP/build/docker/mosquitto-reloader.py"

cat >"$TMP/config/mosquitto.conf" <<'CONF'
persistence false
user mosquitto
listener 1883
allow_anonymous false
password_file /mosquitto/config/passwd
acl_file /mosquitto/config/acl
log_dest file /mosquitto/log/mosquitto.log
log_type all
CONF

cat >"$TMP/config/acl" <<'ACL'
user probe
topic write allowed/#

user reader
topic read #
ACL

cat >"$TMP/docker-compose.yml" <<COMPOSE
services:
  mosquitto:
    image: $BROKER_IMAGE
    init: true
    volumes:
      - ./config:/mosquitto/config
      - ./log:/mosquitto/log

  reloader:
    image: $IMAGE
    pid: "service:mosquitto"
    user: "1883:1883"
    environment:
      OWNER_ACL_RELOAD_TOKEN: "$RELOAD_TOKEN"
      MOSQUITTO_LOG_PATH: /mosquitto/log/mosquitto.log
    volumes:
      - ./config:/mosquitto/config
      - ./log:/mosquitto/log
COMPOSE

publish() {
  docker run --rm --network "$NET" --entrypoint mosquitto_pub "$BROKER_IMAGE" \
    -h mosquitto -u probe -P "$PUBLISH_PASSWORD" -t "$1" -m "$2" >/dev/null
}

# Start a single-shot subscriber in the main shell so `wait` can reap it.
start_subscriber() {
  docker run --rm --network "$NET" --entrypoint mosquitto_sub "$BROKER_IMAGE" \
    -h mosquitto -u reader -P "$SUBSCRIBE_PASSWORD" -t "$1" -C 1 -W 4 >"$2" 2>&1 &
  SUB_PID=$!
}

echo "== building $IMAGE"
docker build -q -t "$IMAGE" "$TMP/build" >/dev/null

docker run --rm -v "$TMP/log:/log" "$HELPER_IMAGE" sh -c \
  'touch /log/mosquitto.log && chown 1883:1883 /log/mosquitto.log && chmod 640 /log/mosquitto.log'
docker run --rm -v "$TMP/config:/m" --entrypoint mosquitto_passwd "$BROKER_IMAGE" -b -c /m/passwd probe "$PUBLISH_PASSWORD"
docker run --rm -v "$TMP/config:/m" --entrypoint mosquitto_passwd "$BROKER_IMAGE" -b /m/passwd reader "$SUBSCRIBE_PASSWORD"
docker run --rm -v "$TMP/config:/m" "$HELPER_IMAGE" chown -R 1883:1883 /m

docker compose -p "$PROJECT" -f "$TMP/docker-compose.yml" up -d
for _ in $(seq 1 30); do
  if docker exec "$MOSQ" sh -c 'nc -z 127.0.0.1 1883' 2>/dev/null; then break; fi
  sleep 1
done

pid1=$(docker exec "$MOSQ" cat /proc/1/comm | tr -d '\r\n')
broker_pid=$(docker exec "$MOSQ" sh -c \
  'for p in /proc/[0-9]*; do [ "$(cat $p/comm 2>/dev/null)" = mosquitto ] && echo ${p#/proc/}; done; true')
[ "$pid1" = "docker-init" ] && ok "PID 1 is docker-init" || bad "PID 1 is '$pid1'"
if [ -n "$broker_pid" ] && [ "$broker_pid" != "1" ]; then
  ok "broker runs at PID $broker_pid behind the shim"
else
  bad "broker PID is '$broker_pid'"
fi
broker_start_before=$(docker inspect -f '{{.State.StartedAt}}' "$MOSQ")

# Baseline: probe has no write grant on denied/#, so the reader gets nothing.
start_subscriber denied/x "$TMP/before.out"
sleep 2
publish denied/x before-1
publish denied/x before-2
wait "$SUB_PID" || true
if grep -q before "$TMP/before.out"; then
  bad "denied publish was delivered before the ACL change"
else
  ok "denied publish not delivered before the ACL change"
fi

docker run --rm -v "$TMP/config:/m" "$HELPER_IMAGE" sh -c \
  "printf '\nuser probe\ntopic write denied/#\n' >> /m/acl"

reload_status=$(docker exec "$RELOADER" python3 -c '
import os
import urllib.request

request = urllib.request.Request(
    "http://127.0.0.1:8080/reload",
    data=b"{}",
    method="POST",
    headers={"Authorization": "Bearer " + os.environ["OWNER_ACL_RELOAD_TOKEN"]},
)
print(urllib.request.urlopen(request, timeout=10).status)
')
[ "$reload_status" = "204" ] && ok "reloader returned 204" || bad "reloader returned $reload_status"

# After the reload the same publish must reach the reader.
start_subscriber denied/x "$TMP/after.out"
sleep 2
publish denied/x after-1
publish denied/x after-2
wait "$SUB_PID" || true
if grep -q after "$TMP/after.out"; then
  ok "ACL change took effect after reload"
else
  bad "ACL change did not take effect after reload"
fi

broker_start_after=$(docker inspect -f '{{.State.StartedAt}}' "$MOSQ")
[ "$broker_start_before" = "$broker_start_after" ] \
  && ok "broker was not restarted" \
  || bad "broker restarted during the test"

if docker logs "$RELOADER" 2>&1 | grep -q "503"; then
  bad "reloader logged a 503"
else
  ok "reloader logged no 503"
fi

echo "RESULT: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
