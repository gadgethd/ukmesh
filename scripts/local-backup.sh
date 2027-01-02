#!/usr/bin/env bash
# VPS entry point. Keep three sets until remote recovery has been verified.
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
    case "${BACKUP_PROFILE:-live}" in
      live) BACKUP_ALLOW_LOCAL_STAGING=true "$scripts/backup.sh" ;;
      ukmesh-dev) "$scripts/storage/dev-backup.sh" ;;
      *) echo 'Unknown backup profile' >&2; exit 64 ;;
    esac
    ;;
  restore)
    unset RESTORE_ARCHIVE_ORIGIN BACKUP_RECEIPT_SIGNATURE
    (("${#archives[@]}" > 0)) || { echo 'No local backup available' >&2; exit 1; }
    free=$(df --output=avail -B1 "$TMPDIR" | tail -1)
    (( free >= ${MIN_FREE_GB:-10} * 1024 ** 3 )) || { echo 'Insufficient restore space' >&2; exit 1; }
    archive="${archives[-1]}"
    exec ionice -c2 -n7 nice -n 10 "$scripts/restore-drill.sh" "$archive" "${archive%.tar.gz.cms}.receipt.json"
    ;;
  offsite-drill)
    exec ionice -c2 -n7 nice -n 10 python3 "$scripts/offsite_backup.py" drill
    ;;
  *) echo 'Usage: local-backup.sh [backup|restore|offsite-drill]' >&2; exit 64 ;;
esac

archives=("$dir"/backup-*.tar.gz.cms)
(("${#archives[@]}" > 0))
# A failed upload, read-back or signature check must stop local pruning.
limit=3
if [[ -n "${BACKUP_S3_BUCKET:-}" || -n "${BACKUP_OFFSITE_DIR:-}" ]]; then
  limit=$(python3 "$scripts/offsite_backup.py" publish "${archives[-1]}")
  [[ "$limit" == 1 || "$limit" == 3 ]] || { echo 'Invalid remote recovery result' >&2; exit 1; }
fi
# Validate the entire rotation before deleting any local files.
expired=()
kept=0
for ((i=${#archives[@]}-1; i>=0; i--)); do
  archive="${archives[i]}"
  name="${archive##*/}"
  [[ "$name" =~ ^backup-[0-9]{8}T[0-9]{6}Z-[a-f0-9]{12,40}\.tar\.gz\.cms$ ]] || continue
  receipt="${archive%.tar.gz.cms}.receipt.json"
  openssl dgst -sha256 -verify "$BACKUP_RECEIPT_VERIFY_KEY" -signature "$receipt.sig" "$receipt"
  jq -e --arg name "$name" --arg profile "${BACKUP_PROFILE:-live}" '
    .status == "complete" and .archive == $name and
    (((.datasets // []) | any(.=="ukmesh_dev")) == ($profile=="ukmesh-dev"))
  ' "$receipt" >/dev/null
  if (( kept == 0 )); then
    actual=$(sha256sum < "$archive")
    [[ "${actual%% *}" == "$(jq -er .archive_sha256 "$receipt")" ]] || { echo 'Archive checksum mismatch' >&2; exit 1; }
  fi
  if (( kept < limit )); then
    kept=$((kept + 1))
  else
    expired+=("$archive" "$receipt" "$receipt.sig")
  fi
done
(( kept > 0 ))
if (( ${#expired[@]} )); then rm -- "${expired[@]}"; fi
