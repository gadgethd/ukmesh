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
  if [[ "$layout" == consolidated ]]; then
    sql "$layout" <<< 'ALTER TABLE public.owner_sessions SET SCHEMA core'
  fi
  { echo 'BEGIN;'; cat "$script_dir/../backend/src/db/migrations/158_owner_role_grants.sql"; echo 'COMMIT;'; } | sql "$layout"
  sql "$layout" < "$script_dir/lib/restore-owner-grants.sql"
  docker run --rm --network "container:$db" -e "DATABASE_URL=postgresql://postgres@localhost/$layout" \
    -e "OWNER_DATABASE_URL=postgresql://meshcore_owner@localhost/$layout" \
    -v "$script_dir/lib/restore-owner-session.mjs:/app/restore-owner-session.mjs:ro" \
    "$app_image" node /app/restore-owner-session.mjs
done
echo 'Separate and consolidated owner session checks passed'
