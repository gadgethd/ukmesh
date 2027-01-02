#!/usr/bin/env bash
# APP_IMAGE must contain the candidate's built backend and normal dependencies.
set -euo pipefail
script_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
app_image="${APP_IMAGE:?Set APP_IMAGE to the local candidate backend image}"
db="$(docker run -d --network none -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16-bookworm)"
trap 'docker rm -fv "$db" >/dev/null' EXIT
for ((attempt=0; attempt<60; attempt++)); do
  docker exec "$db" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break
  sleep 1
done
sql() { docker exec -i "$db" psql -Xq -v ON_ERROR_STOP=1 -U postgres -d "$1"; }
for bootstrap in bootstrap-backend-roles.sql bootstrap-reader-roles.sql; do sql postgres < "$script_dir/$bootstrap"; done
for layout in separate consolidated; do
  docker exec "$db" createdb -U postgres "$layout"
  sql "$layout" < "$script_dir/../backend/src/db/owner-auth.sql"
  sql "$layout" <<< "INSERT INTO core.owner_accounts(mqtt_username) VALUES('retained-observer'); DROP TABLE core.mqtt_enrollments"
  if [[ "$layout" == consolidated ]]; then
    sql "$layout" <<< 'ALTER TABLE public.owner_sessions SET SCHEMA core'
    sql "$layout" < "$script_dir/../backend/src/db/migrations/165_mqtt_enrollment.sql"
  else
    # Replay the actual full-DEV owner transaction on a pre-enrollment store.
    sql postgres <<< 'CREATE ROLE meshcore_monitor'
    {
      printf '\\set owner_database %s\nBEGIN;\n' "$layout"
      sed -n '/^\\ir access-owner-start.sql/,$p' "$script_dir/full-dev/access.sql" |
        while read -r directive file; do
          [[ "$directive" == '\ir' ]]
          cat "$script_dir/full-dev/$file"
        done
    } | sql "$layout"
    # Restore replays the schema idempotently before granting current privileges.
    sql "$layout" < "$script_dir/../backend/src/db/owner-auth.sql"
  fi
  sql "$layout" < "$script_dir/../backend/src/db/migrations/170_device_observers.sql"
  { echo 'BEGIN;'; cat "$script_dir/../backend/src/db/migrations/158_owner_role_grants.sql"; echo 'COMMIT;'; } | sql "$layout"
  sql "$layout" < "$script_dir/lib/restore-owner-grants.sql"
  sql "$layout" <<'SQL'
SET ROLE meshcore_owner;
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM core.owner_accounts WHERE mqtt_username = 'retained-observer' AND login_method='mqtt') THEN
    RAISE EXCEPTION 'existing owner record lost';
  END IF;
  IF has_table_privilege('meshcore_api','core.device_receipts','SELECT')
     OR has_table_privilege('meshcore_ingest','core.device_witnesses','SELECT') THEN
    RAISE EXCEPTION 'private tables visible to public or legacy services';
  END IF;
END $$;
INSERT INTO core.device_claims(id,session_hash,digest,origin,node_id,mqtt_username,additional,operation,expires_at)
  VALUES(gen_random_uuid(),'private-session','fixture-digest','https://dev.ukmesh.com',repeat('A',64),'retained-observer',true,'link',now());
DELETE FROM core.device_claims WHERE session_hash='private-session';
INSERT INTO core.mqtt_enrollments(id,session_hash,digest,node_id,mqtt_username,additional,expires_at)
  VALUES(gen_random_uuid(),'fixture-session','fixture-digest','fixture-node','retained-observer',false,now());
UPDATE core.mqtt_enrollments SET state='queued' WHERE session_hash='fixture-session';
DELETE FROM core.mqtt_enrollments WHERE session_hash='fixture-session' AND state='queued';
SQL
  docker run --rm --network "container:$db" -e "DATABASE_URL=postgresql://postgres@localhost/$layout" \
    -e "OWNER_DATABASE_URL=postgresql://meshcore_owner@localhost/$layout" \
    -v "$script_dir/lib/restore-owner-session.mjs:/app/restore-owner-session.mjs:ro" \
    "$app_image" node /app/restore-owner-session.mjs
  # A real custom-format dump and restore, wholly inside the disposable DB
  # container. Compare the verifier without printing the password or hash.
  docker run --rm --network "container:$db" -e "OWNER_DATABASE_URL=postgresql://meshcore_owner@localhost/$layout" \
    -v "$script_dir/device-dev/seed-restore.mjs:/app/seed-restore.mjs:ro" \
    "$app_image" node /app/seed-restore.mjs
  fingerprint="SELECT encode(sha256(convert_to(portal_verifier,'UTF8')),'hex') FROM core.owner_accounts WHERE mqtt_username='restore-signed' AND login_method='argon2id'"
  original=$(sql "$layout" <<< "$fingerprint")
  restored="restored_$layout"
  docker exec "$db" pg_dump -U postgres -Fc -f "/tmp/$layout.dump" "$layout"
  docker exec "$db" sha256sum "/tmp/$layout.dump"
  docker exec "$db" createdb -U postgres "$restored"
  docker exec "$db" pg_restore --single-transaction --exit-on-error -U postgres -d "$restored" "/tmp/$layout.dump"
  sql "$restored" < "$script_dir/../backend/src/db/migrations/170_device_observers.sql"
  sql "$restored" < "$script_dir/lib/restore-owner-grants.sql"
  [[ "$original" == "$(sql "$restored" <<< "$fingerprint")" ]]
  sql "$restored" <<'SQL'
SET ROLE meshcore_owner;
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM core.owner_accounts a JOIN core.owner_account_nodes n USING(mqtt_username)
    JOIN core.device_observers d USING(mqtt_username,node_id) JOIN core.device_receipts r USING(node_id)
    JOIN core.device_audit e USING(node_id)
    WHERE a.mqtt_username='restore-signed' AND a.portal_verifier LIKE '$argon2id$%'
    AND n.publishing_method='device' AND n.verification_method='usb-proof'
    AND d.state='probation' AND d.next_check IS NOT NULL AND e.action='extend')
    OR has_table_privilege('meshcore_api','core.device_receipts','SELECT') THEN
    RAISE EXCEPTION 'signed state or private privileges changed on restore';
  END IF;
  BEGIN
    UPDATE core.owner_accounts SET portal_verifier=NULL WHERE mqtt_username='restore-signed';
    RAISE EXCEPTION 'restored password was mutable';
  EXCEPTION WHEN check_violation THEN
    IF SQLERRM<>'IMMUTABLE_OWNER_LOGIN' THEN RAISE; END IF;
  END;
END $$;
SQL
  # Only the temporary DEV fixture uses this grant. The regular restore
  # path keeps the conventional append-only permissions.
  sql "$restored" <<< 'GRANT DELETE ON core.owner_grant_audit TO meshcore_owner'
  docker run --rm --network "container:$db" -e "OWNER_DATABASE_URL=postgresql://meshcore_owner@localhost/$restored" \
    -v "$script_dir/device-dev/expire-restore.mjs:/app/expire-restore.mjs:ro" \
    "$app_image" node /app/expire-restore.mjs
  echo "Verified $layout signed account, private receipt, audit, immutable verifier and trial expiry after pg_restore"
done
echo 'Separate and consolidated owner session checks passed'
