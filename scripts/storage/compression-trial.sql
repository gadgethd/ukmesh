-- Run twice on one freshly restored scratch database, legacy then earlier.
-- The second pass adds chunks. No policy, job or retention setting changes.
-- Use a fixed observation horizon. Rows later than the horizon stay hot.
\set ON_ERROR_STOP on
\if :{?isolated}
\else
  \set isolated 0
\endif
\if :isolated
\else
  DO $$ BEGIN RAISE EXCEPTION 'use a disposable restore with -v isolated=1'; END $$;
\endif
SET timezone='UTC';
SET lock_timeout='5s';
SET statement_timeout='5min';
SET maintenance_work_mem='64MB';
SET search_path=pg_catalog,pg_temp;
SELECT pg_advisory_lock(hashtext('ukmesh:storage-maintenance'));
CREATE TEMP TABLE trial AS
  SELECT s AS schema_name, t AS table_name, :'as_of'::timestamptz AS horizon,
         :'profile' AS profile,
         make_interval(days=>CASE WHEN :'profile'='legacy' AND t<>'node_neighbor_samples' THEN 14 ELSE age END) AS threshold
    FROM (VALUES
      (CASE WHEN EXISTS (SELECT FROM packet_store.cutover) THEN 'packet_store' ELSE 'mesh' END,'packets',3),
      ('mesh','packet_paths',7),('core','node_status_samples',3),('core','node_neighbor_samples',1)
    ) AS choices(s,t,age);
DO $guard$
BEGIN
  IF current_database() !~ '^storage_restore_[a-z0-9_]{1,30}$'
     OR EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled AND job_id>=1000)
     OR EXISTS (SELECT FROM trial WHERE profile NOT IN ('legacy','earlier') OR NOT isfinite(horizon))
  THEN RAISE EXCEPTION 'expected a paused storage_restore_ database, a finite horizon and legacy or earlier profile'; END IF;
  IF EXISTS (
    SELECT FROM timescaledb_information.chunks c JOIN trial t
      ON (c.hypertable_schema,c.hypertable_name)=(t.schema_name,t.table_name)
    WHERE c.is_compressed AND c.range_end > t.horizon - t.threshold
  ) THEN RAISE EXCEPTION 'a younger chunk is already compressed, start with a fresh uncompressed restore'; END IF;
END
$guard$;
SELECT format('SELECT public.compress_chunk(%L::regclass, if_not_compressed=>true);',
              format('%I.%I',chunk_schema,chunk_name))
  FROM timescaledb_information.chunks c JOIN trial t
    ON (c.hypertable_schema,c.hypertable_name)=(t.schema_name,t.table_name)
 WHERE NOT is_compressed AND range_end <= t.horizon - t.threshold
 ORDER BY range_end,hypertable_name
\gexec
SELECT t.profile,t.horizon,t.schema_name,t.table_name,t.threshold,
       count(c.chunk_name) AS chunks, count(*) FILTER (WHERE c.is_compressed) AS compressed,
       public.hypertable_size(format('%I.%I',t.schema_name,t.table_name)::regclass) AS bytes
  FROM trial t LEFT JOIN timescaledb_information.chunks c
    ON (c.hypertable_schema,c.hypertable_name)=(t.schema_name,t.table_name)
 GROUP BY 1,2,3,4,5 ORDER BY 3,4;
DROP TABLE pg_temp.trial;
SELECT pg_advisory_unlock(hashtext('ukmesh:storage-maintenance'));
