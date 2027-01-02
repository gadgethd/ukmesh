-- Update the shipped defaults in place. Do not start paused jobs, replace
-- custom policies, change a retention job, or start compressing live history
-- during a deployment. Populated, scheduled jobs use the signed lifecycle CLI.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

DO $migration$
DECLARE
  policy record;
BEGIN
  FOR policy IN
    SELECT j.job_id, j.config, wanted.after_age
    FROM timescaledb_information.jobs j
    JOIN (VALUES ('mesh', 'packets', '3 days'),
                 ('mesh', 'packet_paths', '7 days'),
                 ('core', 'node_status_samples', '3 days'))
      AS wanted(schema_name, table_name, after_age)
      ON j.hypertable_schema = wanted.schema_name AND j.hypertable_name = wanted.table_name
    WHERE j.proc_name = 'policy_compression'
      AND j.config->>'compress_after' = '14 days'
      AND NOT (j.config ? 'compress_created_before')
      AND (NOT j.scheduled OR NOT EXISTS (
        SELECT FROM timescaledb_information.chunks c
        WHERE c.hypertable_schema = j.hypertable_schema AND c.hypertable_name = j.hypertable_name
      ))
  LOOP
    PERFORM public.alter_job(policy.job_id,
      config => policy.config || jsonb_build_object('compress_after', policy.after_age));
  END LOOP;

  -- Seven-day chunks can keep nearly ten days of status rowstore hot.
  -- Change only the default for future chunks. Never rewrite existing data.
  IF EXISTS (SELECT FROM timescaledb_information.dimensions
    WHERE hypertable_schema='core' AND hypertable_name='node_status_samples'
      AND column_name='time' AND time_interval=interval '7 days') THEN
    PERFORM public.set_chunk_time_interval('core.node_status_samples', interval '1 day');
  END IF;
END
$migration$;
