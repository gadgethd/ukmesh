#!/usr/bin/env bash
# Exercise retention with tiny signed fixtures in an isolated directory.
set -euo pipefail
root=$(mktemp -d)
trap 'rm -r -- "$root"' EXIT
cp "$(dirname "$0")/local-backup.sh" "$root/"
cp "$(dirname "$0")/lib/seal-backup.sh" "$root/"
cd "$root"
export TMPDIR=$root/tmp BACKUP_OUTPUT_DIR=$root/backups BACKUP_RECEIPT_VERIFY_KEY=$root/public.pem
unset BACKUP_S3_BUCKET BACKUP_OFFSITE_DIR BACKUP_PROFILE
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out key.pem 2>/dev/null
openssl pkey -in key.pem -pubout -out public.pem
# Exercise the common archive writer independently of the Docker captures.
# Tiny chunks force a real multi-record CMS round trip on both profiles.
openssl req -x509 -key key.pem -subj /CN=fixture/ -days 1 -out cert.pem
for profile in live ukmesh-dev; do
  (
    tmp_dir="$root/$profile"
    payload_dir="$tmp_dir/payload"
    output_dir="$tmp_dir/out"
    mkdir -p "$payload_dir" "$output_dir" "$tmp_dir/recovered"
    encryption_cert="$root/cert.pem"
    signing_key="$root/key.pem"
    started_at=$(date -u +%FT%T.000Z)
    source_revision=$(printf '%040d' 1)
    mosquitto_image_id=sha256:$(printf '%064d' 2)
    owner_layout=separate
    backup_id=backup-20260101T010000Z-0123456789ab
    schema_version=181
    companion_datasets='[]'
    if [[ $profile == ukmesh-dev ]]; then companion_datasets='["ukmesh_dev"]'; fi
    cms_part_bytes=4096
    echo '{"packets":3,"nodes":1}' > "$tmp_dir/analytics-baseline.json"
    head -c 10000 /dev/urandom > "$payload_dir/analytics.dump"
    source "$root/seal-backup.sh" >/dev/null
    [[ "$backup_complete" == true && "$encrypted_part_count" -ge 3 ]]
    openssl dgst -sha256 -verify public.pem -signature "$receipt_path.sig" "$receipt_path"
    [[ $(sha256sum < "$archive_path" | cut -d' ' -f1) == "$(jq -er .archive_sha256 "$receipt_path")" ]]
    jq -e --arg profile "$profile" '(.datasets | any(. == "ukmesh_dev")) == ($profile=="ukmesh-dev")' \
      "$receipt_path" >/dev/null
    {
      read -r magic
      [[ $magic == MESHCORE-CMS-CHUNKS-v1 ]]
      while read -r length; do
        [[ $length =~ ^[0-9]{20}$ ]]
        if (( 10#$length == 0 )); then break; fi
        head -c "$((10#$length))" | openssl cms -decrypt -binary -inform DER -recip cert.pem -inkey key.pem
      done
      [[ $length == 00000000000000000000 && $(wc -c) == 0 ]]
    } < "$archive_path" > "$tmp_dir/recovered.tar.gz"
    tar -C "$tmp_dir/recovered" -xzf "$tmp_dir/recovered.tar.gz"
    cmp "$payload_dir/analytics.dump" "$tmp_dir/recovered/analytics.dump"
    jq -e --slurpfile receipt "$receipt_path" \
      '.analytics_baseline.packets == 3 and .datasets == $receipt[0].datasets' \
      "$tmp_dir/recovered/manifest.json" >/dev/null
  )
done
echo "Both archive profiles round-trip with signed CMS chunks"
cat >backup.sh <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[[ "$BACKUP_ALLOW_LOCAL_STAGING" == true ]]
base=backup-2026010${DAY}T010000Z-0123456789ab
archive="$base.tar.gz.cms"
receipt="$BACKUP_OUTPUT_DIR/$base.receipt.json"
echo "$DAY" > "$BACKUP_OUTPUT_DIR/$archive"
sum=$(sha256sum < "$BACKUP_OUTPUT_DIR/$archive")
jq -n --arg name "$archive" --arg hash "${sum%% *}" '{status:"complete",archive:$name,archive_sha256:$hash}' > "$receipt"
openssl dgst -sha256 -sign key.pem -out "$receipt.sig" "$receipt"
if [[ "$DAY" == 5 ]]; then echo corrupt >> "$BACKUP_OUTPUT_DIR/$archive"; fi
STUB
chmod +x backup.sh
for day in 1 2 3 4; do DAY=$day ./local-backup.sh; done
sets=(backups/backup-*)
[[ ${#sets[@]} == 9 && ${sets[0]} == backups/backup-20260102* ]]
if DAY=5 ./local-backup.sh; then exit 1; fi
sets=(backups/backup-*)
[[ ${#sets[@]} == 12 && ${sets[0]} == backups/backup-20260102* ]]
echo "Local rotation and failed verification checks passed"

cat >offsite_backup.py <<'STUB'
import sys
assert sys.argv[1] == 'publish'
raise SystemExit(75)
STUB
if DAY=6 BACKUP_S3_BUCKET=fixture ./local-backup.sh; then exit 1; fi
if DAY=7 BACKUP_OFFSITE_DIR="$root/fixture" ./local-backup.sh; then exit 1; fi
sets=(backups/backup-*)
[[ ${#sets[@]} == 18 && ${sets[0]} == backups/backup-20260102* ]]
echo "Upload errors preserve every local set"

# A valid signature from another profile must never authorize pruning.
mkdir storage
cat >storage/dev-backup.sh <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
BACKUP_ALLOW_LOCAL_STAGING=true ./backup.sh
receipt="$BACKUP_OUTPUT_DIR/backup-20260108T010000Z-0123456789ab.receipt.json"
jq '.datasets=["ukmesh_dev"]' "$receipt" > "$receipt.new"
mv "$receipt.new" "$receipt"
openssl dgst -sha256 -sign key.pem -out "$receipt.sig" "$receipt"
STUB
chmod +x storage/dev-backup.sh
if DAY=8 BACKUP_PROFILE=ukmesh-dev ./local-backup.sh; then exit 1; fi
sets=(backups/backup-*)
[[ ${#sets[@]} == 21 && ${sets[0]} == backups/backup-20260102* ]]
echo "Wrong profile preserves all local sets"

# Test the restore gate without allocating disk space or starting a database.
cat >df <<'STUB'
#!/usr/bin/env bash
echo "$FREE_BYTES"
STUB
cat >restore-drill.sh <<'STUB'
#!/usr/bin/env bash
touch restore-started
STUB
chmod +x df restore-drill.sh
export PATH="$root:$PATH"
unset MIN_FREE_GB
if FREE_BYTES=$((10 * 1024 ** 3 - 1)) ./local-backup.sh restore; then exit 1; fi
[[ ! -e restore-started ]]
FREE_BYTES=$((10 * 1024 ** 3)) ./local-backup.sh restore
[[ -e restore-started ]]
if MIN_FREE_GB=11 FREE_BYTES=$((10 * 1024 ** 3)) ./local-backup.sh restore; then exit 1; fi
echo "Restore space threshold and override checks passed"
