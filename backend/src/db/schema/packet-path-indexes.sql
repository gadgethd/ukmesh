-- Optional separate window after the packet cutover. The full scan is
-- intentional. Unique builds alone do not prove old compressed batches.
DO $change$
BEGIN
  IF current_setting('ukmesh.path_index_change',true) IS DISTINCT FROM pg_current_xact_id()::text
     OR NOT EXISTS (SELECT FROM packet_store.cutover)
     OR NOT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND granted
       AND mode='ShareRowExclusiveLock' AND relation='mesh.packet_paths'::regclass) THEN
    RAISE EXCEPTION 'use the path-indexes maintenance command after cutover';
  END IF;
  IF EXISTS (SELECT FROM timescaledb_information.jobs
    WHERE hypertable_schema='mesh' AND hypertable_name='packet_paths' AND proc_name='policy_retention') THEN
    RAISE EXCEPTION 'unexpected path retention policy';
  END IF;
  IF (SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
      WHERE i.indrelid='mesh.packet_paths'::regclass AND i.indisvalid AND i.indisready
        AND (c.relname='packet_paths_observation_key_uidx' AND i.indisunique AND
          pg_get_indexdef(i.indexrelid) LIKE '% USING btree ("time", packet_hash, network, COALESCE(rx_node_id, ''''::text), topic)'
          OR c.relname='idx_packet_paths_ml' AND NOT i.indisunique AND
          pg_get_indexdef(i.indexrelid) LIKE '% USING btree ("time", packet_hash, network, COALESCE(rx_node_id, ''''::text), topic, path_hash_size_bytes) WHERE ((path_hash_size_bytes > 1) AND (path_hashes IS NOT NULL))'
          OR c.relname='packet_paths_time_idx' AND NOT i.indisunique AND
          pg_get_indexdef(i.indexrelid) LIKE '% USING btree ("time" DESC)')) <> 3 THEN
    RAISE EXCEPTION 'custom or missing path indexes';
  END IF;
  IF EXISTS (SELECT FROM mesh.packet_paths WHERE observation_id IS NOT NULL
      GROUP BY time,observation_id HAVING count(*)>1) THEN
    RAISE EXCEPTION 'duplicate time and observation UUID in path history';
  END IF;
  CREATE UNIQUE INDEX packet_paths_reception_uidx ON mesh.packet_paths(time,observation_id);
  -- Preserve the old idempotency fallback for missing observers or UUIDs.
  CREATE UNIQUE INDEX packet_paths_legacy_uidx ON mesh.packet_paths
    (time,packet_hash,network,COALESCE(rx_node_id,''),topic)
    WHERE observation_id IS NULL OR rx_node_id IS NULL;
  CREATE INDEX packet_paths_brin ON mesh.packet_paths USING brin(time) WITH (pages_per_range=32);
  DROP INDEX mesh.packet_paths_observation_key_uidx;
  DROP INDEX mesh.idx_packet_paths_ml;
  DROP INDEX mesh.packet_paths_time_idx;
END $change$;
