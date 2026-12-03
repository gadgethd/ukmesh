#!/usr/bin/env bash
# Exercise the actual broker ABI and its password-file chain on a private loopback.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
image=${ENROLLMENT_BROKER_IMAGE:-ukmesh-enrollment-broker:test}
docker build --tag "$image" "$repo/mosquitto/enrollment"
docker run --rm --network none --user 0 --entrypoint sh "$image" -eu -c '
  mkdir /tmp/accounts
  name=obs-000000000000000000000001
  password=$(head -c 18 /dev/urandom | base64)
  mosquitto_passwd -b -c /tmp/accounts/passwd "$name" "$password" >/dev/null
  printf "user %s\ntopic write observer/check\n" "$name" >/tmp/accounts/acl
  cat >/tmp/test.conf <<CONFIG
global_plugin /usr/lib/ukmesh_session_scope.so
listener 1883 127.0.0.1
allow_anonymous false
password_file /tmp/accounts/passwd
acl_file /tmp/accounts/acl
log_dest file /mosquitto/log/broker.log
log_type all
CONFIG
  mosquitto_passwd -b /tmp/accounts/passwd fixture-reader "$password" >/dev/null
  printf "user fixture-reader\ntopic read observer/check\n" >> /tmp/accounts/acl
  chown mosquitto:mosquitto /mosquitto/log /tmp/accounts/passwd /tmp/accounts/acl
  mosquitto -c /tmp/test.conf &
  broker=$!
  trap "kill $broker 2>/dev/null || true" EXIT
  for attempt in $(seq 1 50); do
    [ -f /mosquitto/log/.ukmesh-session-scope-v3 ] && break
    sleep 0.1
  done
  mosquitto_sub -h 127.0.0.1 -i live-reader -u fixture-reader -P "$password" -t observer/check -q 1 -C 4 -W 20 > /tmp/received &
  reader=$!
  for attempt in $(seq 1 100); do
    grep -q "Sending SUBACK to live-reader" /mosquitto/log/broker.log && break
    sleep 0.1
  done
  mosquitto_pub -h 127.0.0.1 -i observer-fixture -u "$name" -P "$password" -t observer/check -q 1 -m hello
  grep -q "as ukmesh-enroll/$name/observer-fixture " /mosquitto/log/broker.log
  mkdir -p /mosquitto/config/enrolled-users
  touch /mosquitto/config/enrolled-users/hilltop
  for account in obs.hillside hilltop manual-fixture; do
    mosquitto_passwd -b /tmp/accounts/passwd "$account" "$password" >/dev/null
    printf "user %s\ntopic write observer/check\n" "$account" >> /tmp/accounts/acl
    chown mosquitto:mosquitto /tmp/accounts/passwd
    kill -HUP "$broker"
    for attempt in $(seq 1 100); do
      if mosquitto_pub -h 127.0.0.1 -i signup-check -u "$account" -P "$password" -t observer/check -q 1 -m "$account" 2>/dev/null; then break; fi
      sleep 0.1
    done
  done
  wait "$reader"
  test "$(cat /tmp/received)" = "$(printf "hello\nobs.hillside\nhilltop\nmanual-fixture")"
  grep -q "as ukmesh-enroll/obs.hillside/signup-check " /mosquitto/log/broker.log
  grep -q "as ukmesh-enroll/hilltop/signup-check " /mosquitto/log/broker.log
  grep -q "as signup-check .*manual-fixture" /mosquitto/log/broker.log
  test "$(grep -c " as live-reader " /mosquitto/log/broker.log)" = 1
  if mosquitto_pub -h 127.0.0.1 -u "$name" -P incorrect -t observer/check -q 1 -m hello >/dev/null 2>&1; then exit 1; fi
'
