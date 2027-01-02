-- Rehearse two archive batches and a retry on real rows in a frozen restore.
-- This transaction always rolls back. No trigger or policy is disabled.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='3min';
DO $$
BEGIN
  IF current_database() !~ '^storage_restore_[a-z0-9_]{1,30}$'
      OR EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled)
      OR NOT EXISTS (SELECT FROM packet_store.cutover)
      OR EXISTS (SELECT FROM mesh.ingest_observation_archive)
      OR EXISTS (SELECT FROM mesh.ingest_observation_ledger WHERE created_at<now()-interval '60 days')
  THEN RAISE EXCEPTION 'requires a frozen compact restore before initial archival'; END IF;
END $$;

CREATE TEMP TABLE aged ON COMMIT DROP AS
WITH first_rows AS (
  SELECT seq FROM mesh.ingest_observation_ledger ORDER BY seq LIMIT 5001
), changed AS (
  UPDATE mesh.ingest_observation_ledger l SET created_at=now()-interval '61 days'
  FROM first_rows f WHERE l.seq=f.seq
  RETURNING l.seq,l.observation_id,l.observed_at,l.packet_hash,l.network,l.created_at
)
SELECT * FROM changed;
ANALYZE aged;

CREATE TEMP TABLE batch_timings (moved integer PRIMARY KEY, elapsed_ms numeric);
DO $$
DECLARE started timestamptz;
BEGIN
  IF (SELECT count(*) FROM aged)<>5001 THEN RAISE EXCEPTION 'not enough receipts'; END IF;
  started:=clock_timestamp();
  CALL public.compact_ingest_observation_ledger(NULL,NULL);
  INSERT INTO batch_timings VALUES (5000,round(extract(epoch FROM clock_timestamp()-started)*1000,3));
  IF (SELECT count(*) FROM mesh.ingest_observation_archive)<>5000
    THEN RAISE EXCEPTION 'wrong first batch size'; END IF;
  started:=clock_timestamp();
  CALL public.compact_ingest_observation_ledger(NULL,NULL);
  INSERT INTO batch_timings VALUES (1,round(extract(epoch FROM clock_timestamp()-started)*1000,3));
  IF (SELECT count(*) FROM mesh.ingest_observation_archive)<>5001
    THEN RAISE EXCEPTION 'wrong second batch size'; END IF;
END $$;

SELECT public.compress_chunk(c) FROM public.show_chunks('mesh.ingest_observation_archive') c;
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM timescaledb_information.chunks WHERE hypertable_schema='mesh'
                   AND hypertable_name='ingest_observation_archive' AND is_compressed)
     OR EXISTS (SELECT FROM aged JOIN mesh.ingest_observation_ledger USING(seq))
     OR (SELECT count(*) FROM aged JOIN mesh.ingest_observation_tombstones USING(observation_id))<>5001
     OR NOT EXISTS (SELECT FROM mesh.socket_packet_retention
                      WHERE singleton AND floor >= (SELECT max(seq) FROM aged))
     OR (SELECT count(*) FROM mesh.ingest_observation_history h JOIN aged USING(seq))<>5001
     OR EXISTS (SELECT record_send(a) FROM aged a EXCEPT ALL
       SELECT record_send(h) FROM mesh.ingest_observation_history h JOIN aged USING(seq))
  THEN RAISE EXCEPTION 'archive, replay guard, socket floor or history mismatch'; END IF;
  -- Supply the old positions explicitly so the proof cannot consume a sequence.
  INSERT INTO mesh.ingest_observation_ledger
    (seq,observation_id,observed_at,packet_hash,network,created_at)
    SELECT seq,observation_id,observed_at,packet_hash,network,created_at FROM aged;
  IF FOUND THEN RAISE EXCEPTION 'accepted an archived retry'; END IF;
END $$;
SELECT json_build_object('archived',count(*),'historyMatches',true,'replaysAccepted',0,
  'batchMsByRowCount',(SELECT json_object_agg(moved,elapsed_ms) FROM batch_timings),
  'digest',encode(sha256(string_agg(record_send(a),''::bytea ORDER BY seq)),'hex'))
FROM aged a;
ROLLBACK;
