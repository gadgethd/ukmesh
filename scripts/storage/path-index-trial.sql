-- Isolated restored copy only. Temporarily decompress the path chunks under
-- a maintenance lock, benchmark five candidate layouts, then roll back all
-- data and DDL. Requires free space for an uncompressed copy and its WAL.
-- Usage: psql -XqAt -v as_of=... -v isolated=1 ... -f path-index-trial.sql
\set ON_ERROR_STOP on
\if :{?isolated}
\else
  \set isolated 0
\endif
\if :isolated
\else
  DO $$ BEGIN RAISE EXCEPTION 'use only on an isolated restore with -v isolated=1'; END $$;
\endif
BEGIN;
SET LOCAL timezone='UTC';
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5min';
SET LOCAL maintenance_work_mem='64MB';
SET LOCAL max_parallel_workers_per_gather=0;
DO $guard$
DECLARE item record;
BEGIN
  IF EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled AND job_id>=1000)
    THEN RAISE EXCEPTION 'requires an isolated copy with disabled jobs'; END IF;
  FOR item IN SELECT chunk_schema,chunk_name FROM timescaledb_information.chunks
    WHERE hypertable_schema='mesh' AND hypertable_name='packet_paths' AND is_compressed
  LOOP
    PERFORM public.decompress_chunk(format('%I.%I',item.chunk_schema,item.chunk_name)::regclass);
  END LOOP;
  -- Rebuild every baseline index to remove decompression insertion bloat,
  -- so both the control and the alternatives have bulk-built indexes.
  FOR item IN SELECT chunk_schema,chunk_name FROM timescaledb_information.chunks
    WHERE hypertable_schema='mesh' AND hypertable_name='packet_paths'
  LOOP
    EXECUTE format('REINDEX TABLE %I.%I',item.chunk_schema,item.chunk_name);
  END LOOP;
END $guard$;
ANALYZE mesh.packet_paths;
CREATE FUNCTION pg_temp.path_index_trial(layout text, anchor timestamptz) RETURNS SETOF jsonb
LANGUAGE plpgsql AS $$
DECLARE
  probe record;
  trial integer;
  plan jsonb;
  digest bytea;
  receiver text;
BEGIN
  SELECT rx_node_id INTO STRICT receiver FROM mesh.packet_paths
    WHERE time>=anchor-interval '1 day' AND time<anchor AND rx_node_id IS NOT NULL
    GROUP BY rx_node_id ORDER BY count(*) DESC,rx_node_id LIMIT 1;
  RETURN NEXT (SELECT jsonb_build_object('layout',layout,'bytes',public.hypertable_size('mesh.packet_paths'),
      'indexBytes', sum(pg_indexes_size(format('%I.%I',chunk_schema,chunk_name)::regclass)))
      FROM timescaledb_information.chunks WHERE hypertable_schema='mesh' AND hypertable_name='packet_paths');
  FOR probe IN SELECT * FROM (VALUES
    ('range', 'SELECT count(*),sum(hop_count) FROM mesh.packet_paths WHERE time >= $1-interval ''2 hours'' AND time<$1'),
    ('privacy', 'SELECT count(*) FROM mesh.packet_paths WHERE time >= $1-interval ''1 day'' AND time<$1
      AND (rx_node_id=$2 OR src_node_id=$2)'),
    ('page', 'SELECT observation_id,time FROM mesh.packet_paths
      WHERE time >= $1-interval ''1 day'' AND time<$1 AND observation_id IS NOT NULL
        AND path_hash_size_bytes>1 AND path_hashes IS NOT NULL ORDER BY time,observation_id LIMIT 16000'),
    ('latest', 'SELECT observation_id,time FROM mesh.packet_paths
      WHERE time >= $1-interval ''1 day'' AND time<$1 AND network=''ukmesh''
      ORDER BY time DESC,observation_id DESC LIMIT 100')
  ) AS probes(name,sql)
  LOOP
    EXECUTE 'SELECT sha256(string_agg(sha256(record_send(q)),''''::bytea ORDER BY sha256(record_send(q)))) FROM ('
      ||probe.sql||') q' INTO digest USING anchor, receiver;
    FOR trial IN 1..3 LOOP
      EXECUTE 'EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) '||probe.sql INTO plan USING anchor,receiver;
      RETURN NEXT jsonb_build_object('layout',layout,'probe',probe.name,'run',trial,
        'ms',plan->0->'Execution Time','blocks', (plan->0->'Plan'->>'Shared Hit Blocks')::int +
        (plan->0->'Plan'->>'Shared Read Blocks')::int,
        'indexes',jsonb_path_query_array(plan,'$.**."Index Name"'),'sha256',encode(digest,'hex'));
    END LOOP;
  END LOOP;
END $$;
SELECT * FROM pg_temp.path_index_trial('original',:'as_of');
DROP INDEX mesh.packet_paths_time_idx;
CREATE INDEX packet_paths_brin ON mesh.packet_paths USING brin(time) WITH (pages_per_range=32);
SELECT * FROM pg_temp.path_index_trial('brin',:'as_of');
DROP INDEX mesh.packet_paths_brin;
CREATE UNIQUE INDEX packet_paths_reception_uidx ON mesh.packet_paths(time,observation_id);
CREATE UNIQUE INDEX packet_paths_legacy_uidx ON mesh.packet_paths(time,packet_hash,network,COALESCE(rx_node_id,''),topic)
  WHERE observation_id IS NULL OR rx_node_id IS NULL;
DROP INDEX mesh.packet_paths_observation_key_uidx;
DROP INDEX mesh.idx_packet_paths_ml;
SELECT * FROM pg_temp.path_index_trial('compact',:'as_of');
CREATE INDEX packet_paths_brin ON mesh.packet_paths USING brin(time) WITH (pages_per_range=32);
SELECT * FROM pg_temp.path_index_trial('compact_brin',:'as_of');
DROP INDEX mesh.packet_paths_brin;
CREATE INDEX packet_paths_time_idx ON mesh.packet_paths(time DESC);
SELECT * FROM pg_temp.path_index_trial('compact_time',:'as_of');
ROLLBACK;
