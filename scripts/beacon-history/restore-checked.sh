#!/bin/bash
set -euo pipefail
[[ "$1" =~ ^[0-9]+$ && "$2" =~ ^[0-9]+$ ]] || exit 65
pg=${BACKUP_BEACON_POSTGRES_CONTAINER:-meshcore-infra-timescaledb-1}
source_check=$(docker exec "$pg" psql -XqAt -U meshcore -d meshcore -c "select generation from ops.public_visibility_state where singleton and beacon_public.privacy_ready()")
test "$source_check" = "$1"
test -s "$3"
if grep -qvE '^[0-9]+$' "$3";then exit 65;fi
{
 echo 'CREATE TEMP TABLE accepted(event_id bigint primary key); COPY accepted FROM STDIN;'
 cat "$3"
 echo '\.'
 cat backfill.sql
} |docker exec -i "$pg" psql -XqAt -v ON_ERROR_STOP=1 -v generation="$1" -v revision="$2" -U meshcore -d "${BEACON_PUBLIC_PROJECTION_DATABASE:-ukmesh2_beacon_projection}"
