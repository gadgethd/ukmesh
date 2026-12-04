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
  { echo 'BEGIN;'; cat "$script_dir/../backend/src/db/migrations/158_owner_role_grants.sql"; echo 'COMMIT;'; } | sql "$layout"
  sql "$layout" < "$script_dir/lib/restore-owner-grants.sql"
  sql "$layout" <<'SQL'
SET ROLE meshcore_owner;
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM core.owner_accounts WHERE mqtt_username = 'retained-observer') THEN
    RAISE EXCEPTION 'existing owner record lost';
  END IF;
END $$;
INSERT INTO core.mqtt_enrollments(id,session_hash,digest,node_id,mqtt_username,additional,expires_at)
  VALUES(gen_random_uuid(),'fixture-session','fixture-digest','fixture-node','retained-observer',false,now());
UPDATE core.mqtt_enrollments SET state='queued' WHERE session_hash='fixture-session';
DELETE FROM core.mqtt_enrollments WHERE session_hash='fixture-session' AND state='queued';
SQL
  docker run --rm --network "container:$db" -e "DATABASE_URL=postgresql://postgres@localhost/$layout" \
    -e "OWNER_DATABASE_URL=postgresql://meshcore_owner@localhost/$layout" \
    -v "$script_dir/lib/restore-owner-session.mjs:/app/restore-owner-session.mjs:ro" \
    "$app_image" node /app/restore-owner-session.mjs
done
echo 'Separate and consolidated owner session checks passed'
