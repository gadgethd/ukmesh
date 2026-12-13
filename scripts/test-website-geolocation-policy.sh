#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
fixture="$(mktemp -d)"
edge=""
cleanup() { if [[ -n "$edge" ]]; then docker rm -f "$edge" >/dev/null; fi; rm -rf -- "$fixture"; }
trap cleanup EXIT
mkdir -p "$fixture/site"/{docs,repeater}
printf '<!doctype html><title>Fixture</title>' | tee "$fixture/site"/{docs,repeater}/index.html > "$fixture/site/index.html"
# Run both companion listeners in the isolated website container.
sed 's/companion-origins:/127.0.0.1:/g' nginx.website.conf > "$fixture/website.conf"
mkdir -p "$fixture"/{core,feed,packets/assets}
echo CoreScope > "$fixture/core/index.html"
echo Beacon > "$fixture/feed/ukmesh-feed.html"
echo fixture > "$fixture/core/app.js"
echo Packets > "$fixture/packets/packets.html"
echo packet-script > "$fixture/packets/assets/packets.js"
chmod -R a+rX "$fixture"
image="$(awk '$1 == "FROM" && $2 ~ /^nginx@|^nginx:/ {print $2}' Dockerfile.website)"
edge="$(docker run -d --network none -v "$fixture/site:/usr/share/nginx/html:ro" \
  -v "$fixture/core:/srv/corescope/public:ro" \
  -v "$fixture/packets:/srv/beacon-packets:ro" \
  -v "$fixture/feed:/srv/beacon-feed:ro" \
  -v "$PWD/deploy/companions/origins.conf:/etc/nginx/conf.d/origins.conf:ro" \
  -v "$PWD/scripts/full-dev/corescope-app:/etc/nginx/corescope-app:ro" \
  -v "$PWD/scripts/full-dev/ingress:/etc/nginx/ukmesh-ingress:ro" \
  -v "$PWD/nginx.hopreach.conf:/etc/nginx/snippets/nginx.hopreach.conf:ro" \
  -v "$PWD/nginx.hopreach-headers.conf:/etc/nginx/snippets/nginx.hopreach-headers.conf:ro" \
  -v "$fixture/website.conf:/etc/nginx/conf.d/default.conf:ro" \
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

for route in /tools/corescope/ '/tools/corescope/index.html?test=1' /tools/beacon/ /tools/beacon/channels.html /tools/beacon/packets.html; do
  response="$(docker exec "$edge" wget -S -O - "http://127.0.0.1:8080$route" 2>&1)"
  grep -Fqi 'X-Frame-Options: SAMEORIGIN' <<<"$response"
  grep -Fq "frame-ancestors 'self'" <<<"$response"
  if grep -Eqi "X-Frame-Options: DENY|frame-ancestors 'none'" <<<"$response"; then exit 1; fi
  if [[ "$route" == /tools/corescope/* ]]; then
    grep -Fxq CoreScope <<<"$response"
    grep -Eq 'img-src [^;]*https://nemesh.uk/tiles/' <<<"$response"
    grep -Eq 'img-src [^;]*https://[*].basemaps.cartocdn.com' <<<"$response"
  else
    if [[ "$route" == /tools/beacon/packets.html ]]; then
      grep -Fxq Packets <<<"$response"
    else
      grep -Fxq Beacon <<<"$response"
    fi
    if grep -Eq 'nemesh.uk|cartocdn.com|sha256-' <<<"$response"; then exit 1; fi
  fi
done
for route in /feed /feed/packets /tools/beacon/assets/packets.js /live-map /tools/corescope/app.js; do
  headers="$(docker exec "$edge" wget -S -O /dev/null "http://127.0.0.1:8080$route" 2>&1)"
  grep -Fqi 'X-Frame-Options: DENY' <<<"$headers"
  grep -Fq "frame-ancestors 'none'" <<<"$headers"
done
echo 'Website companion headers passed'
