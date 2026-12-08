#!/usr/bin/env bash
set -euo pipefail
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
source "$repo/scripts/full-dev/runtime.sh"
"${compose[@]}" run --rm --no-deps -T backend node dist/tools/prepareChartSnapshots.js "$@"
