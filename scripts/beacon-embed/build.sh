#!/usr/bin/env bash
# Build static files for the www gateway with the public Beacon API mounted.
set -euo pipefail
cd "$(dirname "$0")/../.."
out=${1:?Supply an empty output directory outside the checkout}
mkdir -p "$out"
out=$(realpath "$out")
if [[ -n $(ls -A "$out") ]]; then
  echo 'Build directory must be empty' >&2
  exit 1
fi
git archive HEAD frontend | tar -x -C "$out"
mkdir -p "$out/third_party/beacon-web"
git -C third_party/beacon-web archive "$(git rev-parse HEAD:third_party/beacon-web)" | tar -x -C "$out/third_party/beacon-web"
cp scripts/beacon-embed/browser-ui.patch "$out/"
cd "$out"
patch --batch --fuzz=0 -p1 <browser-ui.patch
(
  cd third_party/beacon-web
  npm ci
  export VITE_API_BASE=/beacon/api/v1 VITE_SKIP_SPLASH=true
  export VITE_DISABLED_TABS=Channels,Map,Nodes,Observers,Routes,Traces,Atlas,Analytics
  node_modules/.bin/vite build --mode companion --base /tools/beacon/
  mv dist/index.html dist/packets.html
)
cd frontend
npm ci
VITE_APP_HOSTNAME=www.ukmesh.com VITE_BUILD_TARGET=public-website VITE_SITE=ukmesh VITE_HOPREACH_ENABLED=false npm run build
