#!/usr/bin/env bash
# VPS cron entry point. Keep the three newest complete, signed archive sets.
set -euo pipefail
umask 077
export LC_ALL=C
scripts="$(cd -- "$(dirname -- "$0")" && pwd)"
dir="${BACKUP_OUTPUT_DIR:?Set the local archive directory}"
mkdir -p "$dir"
dir="$(cd "$dir" && pwd)"
export BACKUP_OUTPUT_DIR="$dir"
exec 9>"$dir/.local-backup.lock"
flock -n 9
export BACKUP_REQUIRE_COMPANIONS="${BACKUP_REQUIRE_COMPANIONS:-true}"
export TMPDIR="${TMPDIR:-$(dirname "$dir")/.ukmesh-stage}"
mkdir -p "$TMPDIR"
shopt -s nullglob
archives=("$dir"/backup-*.tar.gz.cms)
case "${1:-backup}" in
  backup)
    : "${BACKUP_RECEIPT_VERIFY_KEY:?Set the receipt verification key}"
    BACKUP_ALLOW_LOCAL_STAGING=true "$scripts/backup.sh"
    ;;
  restore)
    (("${#archives[@]}" > 0)) || { echo 'No local backup available' >&2; exit 1; }
    free=$(df --output=avail -B1 "$TMPDIR" | tail -1)
    (( free >= ${MIN_FREE_GB:-10} * 1024 ** 3 )) || { echo 'Insufficient restore space' >&2; exit 1; }
    archive="${archives[-1]}"
    exec ionice -c2 -n7 nice -n 10 "$scripts/restore-drill.sh" "$archive" "${archive%.tar.gz.cms}.receipt.json"
    ;;
  *) echo 'Usage: local-backup.sh [backup|restore]' >&2; exit 64 ;;
esac

archives=("$dir"/backup-*.tar.gz.cms)
(("${#archives[@]}" > 0))
# Never count a partial set toward the three retained backups.
kept=0
for ((i=${#archives[@]}-1; i>=0; i--)); do
  archive="${archives[i]}"
  name="${archive##*/}"
  [[ "$name" =~ ^backup-[0-9]{8}T[0-9]{6}Z-[a-f0-9]{12,40}\.tar\.gz\.cms$ ]] || continue
  receipt="${archive%.tar.gz.cms}.receipt.json"
  openssl dgst -sha256 -verify "$BACKUP_RECEIPT_VERIFY_KEY" -signature "$receipt.sig" "$receipt"
  jq -e --arg name "$name" '.status == "complete" and .archive == $name' "$receipt" >/dev/null
  if (( kept == 0 )); then
    actual=$(sha256sum < "$archive")
    [[ "${actual%% *}" == "$(jq -er .archive_sha256 "$receipt")" ]] || { echo 'Archive checksum mismatch' >&2; exit 1; }
  fi
  if (( kept < 3 )); then
    kept=$((kept + 1))
  else
    rm -- "$archive" "$receipt" "$receipt.sig"
  fi
done
(( kept > 0 ))
