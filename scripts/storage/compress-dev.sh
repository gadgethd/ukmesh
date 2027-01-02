#!/usr/bin/env bash
# One-off maintenance of frozen sample history. Never enables jobs or drops
# data. The live deployment uses the signed db:lifecycle operator commands.
set -euo pipefail
umask 077
export DOCKER_HOST=unix:///var/run/docker.sock
unset DOCKER_CONTEXT
here="$(cd -- "$(dirname -- "$0")" && pwd)"
target=${1:?expected packets, packet_paths, node_status_samples or node_neighbor_samples}
snapshot=${2:?expected signed Dev backup directory}
[[ ${3:-} == "--approve=compress-dev-$target" ]] || { echo "Expected --approve=compress-dev-$target" >&2; exit 64; }
case "$target" in
  packets|node_status_samples) days=3 ;;
  packet_paths) days=7 ;;
  node_neighbor_samples) days=1 ;;
  *) echo 'Unsupported Dev compression target' >&2; exit 64 ;;
esac
if [[ $# == 3 ]]; then
  db=ukmesh-sample-db
  name=meshcore
  [[ $(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$db") == ukmesh-sample ]]
else
  db=${4:?expected rehearsal container}
  name=${5:?expected restored database name}
  [[ $# == 5 && $db =~ ^ukmesh-storage-rehearsal-[a-z0-9-]+$ && $name =~ ^storage_restore_[a-z0-9_]{1,30}$ ]]
fi
"$here/dev-snapshot.sh" verify "$snapshot"
docker exec -i "$db" psql -XqAt -v ON_ERROR_STOP=1 -U meshcore -d "$name" \
  -v target="$target" -v days="$days" <<'SQL'
SET timezone='UTC';
SET lock_timeout='5s';
SET statement_timeout='5min';
SET maintenance_work_mem='64MB';
SET search_path=pg_catalog,pg_temp;
SELECT pg_advisory_lock(hashtext('ukmesh:storage-maintenance'));
CREATE TEMP TABLE requested AS SELECT :'target' AS name,make_interval(days=>:days) AS age,
  CASE WHEN :'target'='packets' AND EXISTS (SELECT FROM packet_store.cutover) THEN 'packet_store'
       WHEN :'target' IN ('packets','packet_paths') THEN 'mesh' ELSE 'core' END AS schema_name;
DO $$
BEGIN
  IF (SELECT count(*) FROM timescaledb_information.jobs j JOIN requested t
        ON j.hypertable_schema=t.schema_name AND j.hypertable_name=t.name
       WHERE j.proc_name='policy_compression' AND NOT j.scheduled
         AND (j.config->>'compress_after')::interval=t.age AND NOT j.config ? 'compress_created_before')<>1
     OR EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled AND proc_name='policy_retention')
  THEN RAISE EXCEPTION 'expected frozen Dev policies with reviewed compression ages'; END IF;
END $$;
-- Each statement commits one closed chunk. A timeout leaves prior chunks
-- complete. Re-running never decompresses, rewrites or reopens a chunk.
SELECT format('SELECT public.compress_chunk(%L::regclass,if_not_compressed=>true);',
              format('%I.%I',c.chunk_schema,c.chunk_name))
  FROM timescaledb_information.chunks c JOIN requested t
    ON c.hypertable_schema=t.schema_name AND c.hypertable_name=t.name
 WHERE NOT c.is_compressed AND c.range_end<=now()-t.age ORDER BY c.range_end
\gexec
SELECT t.schema_name,t.name,count(c.chunk_name),count(*) FILTER (WHERE c.is_compressed),
       count(*) FILTER (WHERE NOT c.is_compressed AND c.range_end<=now()-t.age) AS overdue
  FROM requested t LEFT JOIN timescaledb_information.chunks c
    ON c.hypertable_schema=t.schema_name AND c.hypertable_name=t.name
 GROUP BY 1,2;
SQL
