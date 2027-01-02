#!/usr/bin/env bash
# Manage just the two existing observation archive jobs on the Dev sample.
# Moving history must preserve the UUID guard and invalidate stale sockets.
set -euo pipefail
umask 077
export DOCKER_HOST=unix:///var/run/docker.sock LC_ALL=C
unset DOCKER_CONTEXT
here=$(cd -- "$(dirname -- "$0")" && pwd)
case "${1:-}" in
  plan) [[ $# == 1 ]] ;;
  resume|pause) [[ $# == 2 && $2 == "--approve=$1-dev-ledger" ]] ;;
  *) echo 'Usage: dev-ledger.sh plan | resume --approve=resume-dev-ledger | pause --approve=pause-dev-ledger' >&2; exit 64 ;;
esac
db=ukmesh-sample-db
[[ $(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}:{{index .Config.Labels "com.docker.compose.service"}}' "$db") == ukmesh-sample:db ]]
if [[ $1 == resume ]]; then
  # Take one immutable copy for signature verification and all subsequent reads.
  source "$here/../lib/restore-receipt-key.sh"
  key=${RESTORE_RECEIPT_VERIFY_KEY:?expected separate verification key}
  receipt="${RESTORE_RECEIPT_DIR:?expected Dev application restore receipt directory}/latest.json"
  check_restore_key_location "$key" "$RESTORE_RECEIPT_DIR"
  pin=$(verify_restore_key_fingerprint "$key" "${RESTORE_RECEIPT_VERIFY_KEY_SHA256:?expected restore key pin}")
  copy=$(mktemp)
  trap 'rm -f -- "$copy"' EXIT
  cp "$receipt" "$copy"
  openssl dgst -sha256 -verify "$key" -signature "$receipt.sig" "$copy"
  image=$(docker inspect -f '{{.Image}}' ukmesh-full-backend-1)
  jq -e --arg image "$image" --arg pin "sha256:$pin" '
    .format=="meshcore-restore-receipt-v1" and .status=="verified"
    and .application_image_id==$image and .verify_key_sha256==$pin
    and (.schema_version|type=="number" and .>=182)
    and (.datasets|contains(["ukmesh_dev","analytics","owner_auth"]))
    and .checks.integrity=="passed" and .checks.migrations=="passed" and .checks.timescale_restore=="passed"
    and ((now-(.restore_verified_at|sub("\\.[0-9]+Z$";"Z")|fromdateiso8601)) as $age
         | $age>=0 and $age<7*86400)' "$copy" >/dev/null
fi
docker exec -i "$db" psql -XqAt -U meshcore -d meshcore -v ON_ERROR_STOP=1 -v action="$1" <<'SQL'
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='45s';
SET LOCAL search_path=pg_catalog,pg_temp;
SELECT :'action'='resume' AS resume, :'action'<>'plan' AS applying \gset
\if :applying
SELECT pg_advisory_xact_lock(hashtext('ukmesh:storage-maintenance'));
\endif
CREATE TEMP TABLE targets ON COMMIT DROP AS
SELECT job_id, proc_name, schedule_interval, scheduled, config
FROM timescaledb_information.jobs
WHERE (proc_schema='public' AND proc_name='compact_ingest_observation_ledger')
   OR (proc_name='policy_compression' AND hypertable_schema='mesh'
       AND hypertable_name='ingest_observation_archive');
DO $$
BEGIN
  IF (SELECT count(*) FROM targets)<>2
     OR NOT EXISTS (SELECT FROM targets WHERE proc_name='compact_ingest_observation_ledger'
                      AND schedule_interval=interval '1 minute')
     OR NOT EXISTS (SELECT FROM targets WHERE proc_name='policy_compression'
                      AND (config->>'compress_after')::interval=interval '14 days'
                      AND NOT config ? 'compress_created_before')
    THEN RAISE EXCEPTION 'unexpected observation archive policy'; END IF;
END $$;
\if :resume
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM packet_store.cutover)
     OR NOT EXISTS (SELECT FROM public.schema_migrations WHERE name='182_sparse_hash_lookups.sql')
     OR (SELECT count(*) FROM pg_trigger WHERE tgrelid='mesh.ingest_observation_ledger'::regclass
           AND tgenabled IN ('O','A') AND tgname IN ('ingest_observation_archive_guard','socket_packet_retention_on_delete'))<>2
     OR EXISTS (SELECT FROM timescaledb_information.jobs WHERE proc_name='policy_retention'
                AND hypertable_schema='mesh' AND hypertable_name IN ('ingest_observation_archive','packet_paths'))
    THEN RAISE EXCEPTION 'expected compact Dev with replay guards and unexpired history'; END IF;
END $$;
\endif
\if :applying
SELECT public.alter_job(job_id,scheduled=>:'resume'::boolean) FROM targets WHERE scheduled<>:'resume'::boolean;
\endif
WITH batch AS (
  SELECT created_at FROM mesh.ingest_observation_ledger ORDER BY seq LIMIT 5000
)
SELECT json_build_object('firstBatchEligible',(SELECT count(*) FROM batch WHERE created_at<now()-interval '60 days'),
  'jobs',json_agg(json_build_object('id',j.job_id,'name',j.proc_name,'scheduled',j.scheduled)
    ORDER BY j.job_id))
FROM timescaledb_information.jobs j JOIN targets USING(job_id);
COMMIT;
SQL
