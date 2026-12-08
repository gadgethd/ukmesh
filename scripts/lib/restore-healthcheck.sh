#!/usr/bin/env bash
set -euo pipefail
umask 077
payload=$1
destination=$2
# Only an empty new directory is eligible for a drill.
mkdir -m 700 -- "$destination"
for name in observer.json session-results.json; do
  jq -ej --arg name "$name" '.[$name] | strings' "$payload" > "$destination/$name"
done
jq -es 'length == 1 and (.[0] | type == "object")' "$destination/observer.json" >/dev/null 2>&1
jq -es 'length == 1 and (.[0] | type == "array" or (type == "object" and (.sessions | type == "array")))' \
  "$destination/session-results.json" >/dev/null 2>&1
