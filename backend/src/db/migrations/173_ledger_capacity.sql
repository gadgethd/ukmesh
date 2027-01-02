-- One 5,000-row compaction per minute can move 7.2M rows/day. Keep the
-- 60-day replay horizon, immutable UUID guards, and existing enabled state.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

CREATE OR REPLACE PROCEDURE public.compact_ingest_observation_ledger(IN job_id integer, IN config jsonb)
 LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
AS $procedure$
DECLARE cutoff TIMESTAMPTZ := NOW() - INTERVAL '60 days';
BEGIN
  -- One bounded transaction per job. Never remove UUID dedupe guards, sequence
  -- history, aggregate inputs, packet_paths, or raw packet retention evidence.
  -- Do not contend with writers or dirty 5,000 hot tuples on a no-op pass.
  -- Probe the same bounded prefix, then re-read under the original fence.
  IF NOT EXISTS (SELECT FROM (
    SELECT created_at FROM mesh.ingest_observation_ledger ORDER BY seq LIMIT 5000
  ) candidates WHERE created_at < cutoff) THEN RETURN; END IF;
  PERFORM pg_advisory_xact_lock(hashtext('meshcore:packet-batch-writer'));
  WITH candidates AS MATERIALIZED (
    SELECT * FROM mesh.ingest_observation_ledger ORDER BY seq LIMIT 5000 FOR UPDATE
  ), cold AS MATERIALIZED (
    SELECT * FROM candidates WHERE created_at < cutoff
  ), archived AS (
    INSERT INTO mesh.ingest_observation_archive
      (seq, observation_id, observed_at, packet_hash, network, created_at)
    SELECT seq, observation_id, observed_at, packet_hash, network, created_at FROM cold
    RETURNING observation_id
  ), guarded AS (
    INSERT INTO mesh.ingest_observation_tombstones (observation_id)
    SELECT observation_id FROM archived
    ON CONFLICT (observation_id) DO UPDATE SET observation_id = EXCLUDED.observation_id
    RETURNING observation_id
  )
  DELETE FROM mesh.ingest_observation_ledger ledger USING guarded
  WHERE ledger.observation_id = guarded.observation_id;
END;
$procedure$;

SELECT public.alter_job(job_id, schedule_interval => INTERVAL '1 minute')
FROM timescaledb_information.jobs
WHERE proc_schema = 'public' AND proc_name = 'compact_ingest_observation_ledger'
  AND schedule_interval = INTERVAL '5 minutes';
