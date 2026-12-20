#!/usr/bin/env bash
# Exercise retention with tiny signed fixtures in an isolated directory.
set -euo pipefail
root=$(mktemp -d)
trap 'rm -r -- "$root"' EXIT
cp "$(dirname "$0")/local-backup.sh" "$root/"
cd "$root"
export TMPDIR=$root/tmp BACKUP_OUTPUT_DIR=$root/backups BACKUP_RECEIPT_VERIFY_KEY=$root/public.pem
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out key.pem 2>/dev/null
openssl pkey -in key.pem -pubout -out public.pem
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
