#!/usr/bin/env bash
set -euo pipefail

# Exercise the configured command at its real endpoint inside the backend image.
config=$(docker compose -f docker-compose.yml -f scripts/full-dev/compose.yml config \
  --no-consistency --no-interpolate --format json)
mapfile -t probe < <(jq -er '.services["external-test"].healthcheck.test[]' <<<"$config")
[[ ${probe[0]} == CMD && ${probe[1]} == wget ]]
docker run --rm --network none --read-only --cap-drop ALL --memory 64m --memory-swap 64m \
  -v "$PWD/scripts/full-dev/external-test.mjs:/dev-tools/external-test.mjs:ro" \
  --entrypoint sh "${APP_IMAGE:?backend image required}" -eu -c '
    must_fail() { if "$@"; then echo "Unexpected healthy response" >&2; exit 1; fi; }
    must_fail "$@"
    node /dev-tools/external-test.mjs &
    server=$!
    for attempt in $(seq 1 50); do
      if "$@"; then break; fi
      sleep .1
    done
    "$@"
    kill "$server"; wait "$server" || :
    node -e "require(\"node:http\").createServer((req,res)=>{res.writeHead(503);res.end()}).listen(8080,\"127.0.0.1\")" &
    # The listener stays alive until container exit. Wait for its actual HTTP response.
    for attempt in $(seq 1 50); do
      if wget -S -O /dev/null http://127.0.0.1:8080/healthz 2>&1 | grep -q "503"; then
        must_fail "$@"; exit 0
      fi
      sleep .1
    done
    exit 1
  ' sh "${probe[@]:1}"
