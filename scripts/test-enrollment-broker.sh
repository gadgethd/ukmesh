#!/usr/bin/env bash
# Exercise the actual broker ABI and its password-file chain on a private loopback.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
image=${ENROLLMENT_BROKER_IMAGE:-ukmesh-enrollment-broker:test}
docker build --tag "$image" "$repo/mosquitto/enrollment"
docker run --rm --network none --user 0 --entrypoint sh "$image" -eu -c '
  name=obs-000000000000000000000001
  password=$(head -c 24 /dev/urandom | base64)
  mosquitto_passwd -b -c /tmp/test.passwd "$name" "$password" >/dev/null
  printf "user %s\ntopic write observer/check\n" "$name" >/tmp/test.acl
  cat >/tmp/test.conf <<CONFIG
global_plugin /usr/lib/ukmesh_session_scope.so
listener 1883 127.0.0.1
allow_anonymous false
password_file /tmp/test.passwd
acl_file /tmp/test.acl
log_dest file /mosquitto/log/broker.log
log_type all
CONFIG
  chown mosquitto:mosquitto /mosquitto/log /tmp/test.passwd /tmp/test.acl
  mosquitto -c /tmp/test.conf &
  broker=$!
  trap "kill $broker 2>/dev/null || true" EXIT
  for attempt in $(seq 1 50); do
    [ -f /mosquitto/log/.ukmesh-session-scope ] && break
    sleep 0.1
  done
  mosquitto_pub -h 127.0.0.1 -i observer-fixture -u "$name" -P "$password" -t observer/check -q 1 -m hello
  grep -q "as ukmesh-enroll/$name/observer-fixture " /mosquitto/log/broker.log
  if mosquitto_pub -h 127.0.0.1 -u "$name" -P incorrect -t observer/check -q 1 -m hello >/dev/null 2>&1; then exit 1; fi
'
