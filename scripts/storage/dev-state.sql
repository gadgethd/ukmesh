-- Post-switch inspection for the managed Dev pair. Works on a paused
-- restore too. Compare job state with the intended stage of deployment.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='3min';
SET LOCAL timezone='UTC';
DO $check$
BEGIN
  IF (SELECT relkind FROM pg_class WHERE oid='mesh.packets'::regclass)<>'v'
     OR (SELECT count(*) FROM packet_store.cutover)<>1
     OR NOT EXISTS (SELECT FROM timescaledb_information.hypertables
        WHERE hypertable_schema='packet_store' AND hypertable_name='packets')
     OR EXISTS (SELECT FROM timescaledb_information.hypertables
        WHERE hypertable_schema='mesh' AND hypertable_name='packets')
  THEN RAISE EXCEPTION 'expected the active compact layout'; END IF;

  IF EXISTS (SELECT FROM unnest(ARRAY['meshcore_api','meshcore_ingest','meshcore_worker','meshcore_owner']) r
    CROSS JOIN unnest(ARRAY['packet_store.bodies','packet_store.nodes','packet_store.topics','packet_store.packets','packet_store.hash_aliases']) t
    WHERE has_table_privilege(r,t,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE'))
     OR NOT has_table_privilege('meshcore_ingest','mesh.packets','INSERT')
     OR NOT has_table_privilege('meshcore_api','mesh.packets','SELECT')
     OR NOT has_table_privilege('meshcore_api','mesh.packet_alias_keys','SELECT')
     OR NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='packet_store.packets'::regclass
       AND tgname='packets_note_hash_alias' AND tgenabled IN ('A','O')
       AND tgfoid='packet_store.note_hash_alias()'::regprocedure)
     OR has_table_privilege('meshcore_api','mesh.packets','INSERT,UPDATE,DELETE')
     OR NOT has_column_privilege('meshcore_worker','packet_store.maintenance_packets','is_private','UPDATE')
  THEN RAISE EXCEPTION 'unexpected packet storage grants'; END IF;

  IF (SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
    WHERE i.indrelid='mesh.packet_paths'::regclass AND i.indisvalid AND i.indisready
      AND c.relname IN ('packet_paths_reception_uidx','packet_paths_legacy_uidx','packet_paths_brin'))<>3
  THEN RAISE EXCEPTION 'expected the verified path indexes'; END IF;

  IF EXISTS (SELECT FROM timescaledb_information.jobs
      WHERE hypertable_schema='mesh' AND hypertable_name='packet_paths' AND proc_name='policy_retention')
     OR (SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_schema='packet_store'
      AND hypertable_name='packets' AND proc_name='policy_retention'
      AND (config->>'drop_after')::interval=interval '30 days')<>1
  THEN RAISE EXCEPTION 'unexpected packet or path retention policy'; END IF;
END $check$;

WITH policies AS (
  SELECT j.job_id, j.proc_name, j.hypertable_schema, j.hypertable_name, j.scheduled,
    j.schedule_interval, j.config - 'hypertable_id' AS settings,
    s.last_run_status, s.total_runs, s.total_successes, s.total_failures, s.next_start
  FROM timescaledb_information.jobs j LEFT JOIN timescaledb_information.job_stats s USING(job_id)
  WHERE j.proc_schema='packet_store' OR j.proc_name IN (
    'policy_compression','policy_retention','compact_ingest_observation_ledger')
), chunks AS (
  SELECT c.hypertable_schema, c.hypertable_name, count(*) AS chunks,
    count(*) FILTER (WHERE c.is_compressed) AS compressed,
    count(*) FILTER (WHERE NOT c.is_compressed AND
      c.range_end<=now()-(j.settings->>'compress_after')::interval) AS overdue
  FROM timescaledb_information.chunks c JOIN policies j USING(hypertable_schema,hypertable_name)
  WHERE j.proc_name='policy_compression' GROUP BY 1,2
)
SELECT jsonb_build_object(
  'at', now(),
  'migrationCount', (SELECT count(*) FROM public.schema_migrations),
  'latestMigration', (SELECT max(name) FROM public.schema_migrations),
  'cutover', (SELECT to_jsonb(c)-'singleton' FROM packet_store.cutover c),
  'invalidIndexes', (SELECT count(*) FROM pg_index WHERE NOT indisvalid OR NOT indisready),
  'bodies', (SELECT count(*) FROM packet_store.bodies),
  'nodes', (SELECT count(*) FROM packet_store.nodes),
  'topics', (SELECT count(*) FROM packet_store.topics),
  'hashAliases', (SELECT count(*) FROM packet_store.hash_aliases),
  'charts', (SELECT count(*) FROM analytics.path_days),
  'policies', (SELECT jsonb_agg(p ORDER BY job_id) FROM policies p),
  'chunks', (SELECT jsonb_agg(c ORDER BY hypertable_name) FROM chunks c)
);
COMMIT;
