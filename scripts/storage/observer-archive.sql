-- Optional mixed-load exercise. Only the new, single-publisher observer
-- cluster can run it. Neither the original snapshot nor live Dev is edited.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout='30s';
SET LOCAL statement_timeout='180s';
SET LOCAL search_path=pg_catalog,pg_temp;
DO $$
BEGIN
  IF current_database()<>'storage_restore_observers'
     OR NOT EXISTS (SELECT FROM packet_store.cutover)
     OR (SELECT count(*) FROM timescaledb_information.jobs
         WHERE proc_schema='public' AND proc_name='compact_ingest_observation_ledger'
           AND schedule_interval=interval '1 minute')<>1
  THEN RAISE EXCEPTION 'expected isolated compact observer database and one minute archive job'; END IF;
END $$;
SELECT job_id AS archive_job FROM timescaledb_information.jobs
WHERE proc_schema='public' AND proc_name='compact_ingest_observation_ledger' \gset

\if :prepare
DO $$
BEGIN
  IF EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled)
     OR EXISTS (SELECT FROM mesh.ingest_observation_archive)
     OR EXISTS (SELECT FROM mesh.ingest_observation_ledger WHERE created_at<now()-interval '60 days')
  THEN RAISE EXCEPTION 'expected frozen restore before initial archival'; END IF;
END $$;
-- Keep enough old rows to fill every scheduled batch throughout the run.
-- Compare all six fields afterwards, even if the final job is still due.
CREATE SCHEMA observer_test;
CREATE TABLE observer_test.expected AS
WITH oldest AS MATERIALIZED (
  SELECT seq FROM mesh.ingest_observation_ledger ORDER BY seq LIMIT :old_rows
), moved AS (
  UPDATE mesh.ingest_observation_ledger l SET created_at=now()-interval '61 days'
  FROM oldest WHERE l.seq=oldest.seq
  RETURNING l.seq,l.observation_id,l.observed_at,l.packet_hash,l.network,l.created_at
)
SELECT * FROM moved;
SELECT count(*)=:old_rows AS complete FROM observer_test.expected \gset
\if :complete
\else
  DO $$ BEGIN RAISE EXCEPTION 'not enough ledger rows for this run'; END $$;
\endif
ANALYZE observer_test.expected;
CREATE TABLE observer_test.run AS SELECT clock_timestamp() AS armed;
SELECT job_id FROM public.alter_job(:archive_job,scheduled=>true,
  next_start=>clock_timestamp()+interval '60 seconds') \gset
\else
SELECT job_id FROM public.alter_job(:archive_job,scheduled=>false) \gset
-- The intake is already stopped. Wait for any in-flight batch to finish.
DO $$ BEGIN PERFORM pg_advisory_xact_lock(hashtext('meshcore:packet-batch-writer')); END $$;
CREATE TEMP TABLE measurements AS
  SELECT extract(epoch FROM clock_timestamp()-armed) AS seconds,
    (SELECT count(*) FROM mesh.ingest_observation_archive) AS archived,
    (SELECT count(*) FROM observer_test.expected) AS aged FROM observer_test.run;
DO $$
BEGIN
  IF EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled)
    OR EXISTS (TABLE observer_test.expected EXCEPT ALL
         SELECT seq,observation_id,observed_at,packet_hash,network,created_at
         FROM mesh.ingest_observation_history
         WHERE seq<=(SELECT max(seq) FROM observer_test.expected))
    OR (SELECT count(*) FROM mesh.ingest_observation_history
        WHERE seq<=(SELECT max(seq) FROM observer_test.expected))<>(SELECT aged FROM measurements)
    OR (SELECT count(*) FROM observer_test.expected e
        JOIN mesh.ingest_observation_tombstones t USING(observation_id))<>(SELECT aged FROM measurements)
    OR NOT EXISTS (SELECT FROM mesh.socket_packet_retention WHERE singleton AND
        floor>=(SELECT max(seq) FROM mesh.ingest_observation_archive))
  THEN RAISE EXCEPTION 'scheduled archive, history, guards or socket floor mismatch'; END IF;
END $$;
SELECT json_build_object('aged',aged,'archived',archived,'seconds',seconds,
  'rowsPerMinute',round(archived*60/seconds,2),'successes',s.total_successes,
  'failures',s.total_failures,'lastMs',extract(epoch FROM s.last_run_duration)*1000,
  'historyMatches',true,'guardsMatch',true,'socketFloorValid',true)
FROM measurements CROSS JOIN timescaledb_information.job_stats s WHERE s.job_id=:archive_job;
\endif
COMMIT;
