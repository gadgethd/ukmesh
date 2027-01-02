#!/usr/bin/env bash
# Sourced after capture by the live and Dev entry points. The caller owns
# the staging directory and cleans incomplete files. Publish the signature
# last so a completed set always includes its archive and matching receipt.
completed_at="$(date -u +%Y-%m-%dT%H:%M:%S.000Z)"
manifest_path="$payload_dir/manifest.json"
manifest_files='{}'
while IFS= read -r -d '' payload_file; do
  payload_name="${payload_file##*/}"
  payload_sha256="$(sha256sum "$payload_file" | awk '{print $1}')"
  payload_bytes="$(stat -c '%s' "$payload_file")"
  manifest_files="$(
    jq \
      --arg name "$payload_name" \
      --arg sha256 "$payload_sha256" \
      --argjson bytes "$payload_bytes" \
      '. + {($name): {sha256: $sha256, bytes: $bytes}}' \
      <<<"$manifest_files"
  )"
done < <(
  find "$payload_dir" -maxdepth 1 -type f ! -name manifest.json -print0 \
    | sort -z
)
jq -n \
  --arg backup_id "$backup_id" \
  --arg source_revision "$source_revision" \
  --arg started_at "$started_at" \
  --arg completed_at "$completed_at" \
  --argjson companions "$companion_datasets" \
  --argjson schema_version "$schema_version" \
  --slurpfile baseline "$tmp_dir/analytics-baseline.json" \
  --arg mosquitto_image_id "$mosquitto_image_id" \
  --arg owner_layout "$owner_layout" \
  --argjson files "$manifest_files" \
  '{
    format: "meshcore-backup-manifest-v1",
    backup_id: $backup_id,
    source_revision: $source_revision,
    started_at: $started_at,
    completed_at: $completed_at,
    schema_version: $schema_version,
    datasets: (["analytics", "owner_auth", "mosquitto", "redis", "configuration", "infra_configuration", "health_check"] + $companions),
    analytics_baseline: $baseline[0],
    mosquitto_image_id: $mosquitto_image_id,
    owner_layout: $owner_layout,
    database_acls: true,
    files: $files
  }' >"$manifest_path"

archive_partial="$output_dir/${backup_id}.tar.gz.cms.partial"
archive_path="$output_dir/${backup_id}.tar.gz.cms"
encrypted_parts_dir="$tmp_dir/encrypted-parts"
mkdir -p "$encrypted_parts_dir"
export MESHCORE_BACKUP_ENCRYPTION_CERT="$encryption_cert"
tar -C "$payload_dir" -czf - . \
  | split \
      --bytes="${cms_part_bytes:-134217728}" \
      --numeric-suffixes=0 \
      --suffix-length=4 \
      --filter='openssl cms -encrypt -binary -aes-256-cbc -in - -outform DER -out "${FILE}.cms" "$MESHCORE_BACKUP_ENCRYPTION_CERT"' \
      - "$encrypted_parts_dir/part-"
unset MESHCORE_BACKUP_ENCRYPTION_CERT

printf 'MESHCORE-CMS-CHUNKS-v1\n' >"$archive_partial"
encrypted_part_count=0
for encrypted_part in "$encrypted_parts_dir"/part-*.cms; do
  test -f "$encrypted_part" || {
    echo "backup encryption did not produce any chunks" >&2
    exit 75
  }
  encrypted_part_bytes="$(stat -c '%s' "$encrypted_part")"
  printf '%020d\n' "$encrypted_part_bytes" >>"$archive_partial"
  cat "$encrypted_part" >>"$archive_partial"
  rm -f -- "$encrypted_part"
  encrypted_part_count="$((encrypted_part_count + 1))"
done
test "$encrypted_part_count" -gt 0
printf '%020d\n' 0 >>"$archive_partial"
archive_sha256="$(sha256sum "$archive_partial" | awk '{print $1}')"
archive_bytes="$(stat -c '%s' "$archive_partial")"

receipt_path="$output_dir/${backup_id}.receipt.json"
receipt_partial="${receipt_path}.partial"
jq -n \
  --arg backup_id "$backup_id" \
  --arg source_revision "$source_revision" \
  --arg started_at "$started_at" \
  --arg completed_at "$completed_at" \
  --arg archive "$(basename "$archive_path")" \
  --arg archive_sha256 "$archive_sha256" \
  --argjson archive_bytes "$archive_bytes" \
  --argjson companions "$companion_datasets" \
  --argjson schema_version "$schema_version" \
  '{
    format: "meshcore-backup-receipt-v1",
    backup_id: $backup_id,
    source_revision: $source_revision,
    started_at: $started_at,
    completed_at: $completed_at,
    schema_version: $schema_version,
    archive: $archive,
    archive_sha256: $archive_sha256,
    archive_bytes: $archive_bytes,
    datasets: (["analytics", "owner_auth", "mosquitto", "redis", "configuration", "infra_configuration", "health_check"] + $companions),
    encryption: "CMS-AES-256-CBC-CHUNKED-v1",
    status: "complete"
  }' >"$receipt_partial"
signature_partial="${receipt_path}.sig.partial"
openssl dgst -sha256 -sign "$signing_key" \
  -out "$signature_partial" "$receipt_partial"

mv "$archive_partial" "$archive_path"
mv "$receipt_partial" "$receipt_path"
mv "$signature_partial" "${receipt_path}.sig"
sync "$archive_path" "$receipt_path" "${receipt_path}.sig"
backup_complete="true"

echo "Encrypted backup complete:"
jq -n \
  --arg backup_id "$backup_id" \
  --arg archive "$archive_path" \
  --arg receipt "$receipt_path" \
  --argjson bytes "$archive_bytes" \
  '{backup_id: $backup_id, archive: $archive, receipt: $receipt, encrypted_bytes: $bytes}'
