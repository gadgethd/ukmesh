#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
fixture="$(mktemp -d)"
edge=""
cleanup() { if [[ -n "$edge" ]]; then docker rm -f "$edge" >/dev/null; fi; rm -rf -- "$fixture"; }
trap cleanup EXIT
mkdir -p "$fixture"/{docs,repeater}
printf '<!doctype html><title>Fixture</title>' | tee "$fixture"/{docs,repeater}/index.html > "$fixture/index.html"
chmod -R a+rX "$fixture"
image="$(awk '$1 == "FROM" && $2 ~ /^nginx@|^nginx:/ {print $2}' Dockerfile.website)"
edge="$(docker run -d --network none -v "$fixture:/usr/share/nginx/html:ro" \
  -v "$PWD/nginx.website.conf:/etc/nginx/conf.d/default.conf:ro" \
  -v "$PWD/nginx.security-headers.conf:/etc/nginx/snippets/security-headers.conf:ro" "$image")"
for ((i=0; i<15; i++)); do
  docker exec "$edge" wget -qO /dev/null http://127.0.0.1:8080/ && break
  sleep 1
done
for route in /docs /repeater /repeater/ '/repeater?q=fixture'; do
  headers="$(docker exec "$edge" wget -S -O /dev/null "http://127.0.0.1:8080$route" 2>&1)"
  grep -Fqi 'Permissions-Policy: geolocation=(self), camera=(), microphone=()' <<<"$headers"
done
echo 'Website geolocation headers passed'
