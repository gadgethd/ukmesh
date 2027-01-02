-- No other publisher or database writer may run on the test cluster.
-- Use the commit cursor only as a boundary. Gaps between sequences are legal.
SET statement_timeout = '3min';
SET max_parallel_workers_per_gather = 0;
-- Freeze the lower bound as a literal so every scan sees the same hot
-- chunks. The isolated intake has stopped before any of these checks run.
SELECT coalesce(min(observed_at),'infinity') AS first_reception
FROM mesh.ingest_observation_ledger WHERE seq > :start_seq \gset
WITH fresh AS MATERIALIZED (
  SELECT observation_id, packet_hash, observed_at
  FROM mesh.ingest_observation_ledger WHERE seq > :start_seq
), arrivals AS MATERIALIZED (
  SELECT p.* FROM mesh.packets p JOIN fresh f ON f.observation_id=p.observation_id
    AND f.observed_at=p.time AND f.packet_hash=p.packet_hash
  WHERE p.time >= :'first_reception'::timestamptz
), signed_rows AS (
  SELECT a.*, encode(sha256(convert_to(concat_ws('|', rx_node_id, topic, raw_hex,
      rssi, snr, hop_count, path_hash_size_bytes, array_to_string(path_hashes, ',')), 'UTF8')), 'hex') AS fingerprint
  FROM arrivals a
), physical AS MATERIALIZED (
  SELECT time, observation_id, body_id, packet_uid, network, packet_type, identity_version
  FROM packet_store.packets WHERE time >= :'first_reception'::timestamptz
), packed AS (
  -- Count every physical reception, including any orphan, separately from
  -- successful lookups. This sender expects one exact body per UID.
  SELECT count(*) AS physical, count(f.observation_id) AS matched,
    count(p.body_id) AS referenced, count(b.id) AS resolved, count(DISTINCT b.id) AS bodies,
    count(*) FILTER (WHERE b.last_observed >= p.time AND
      (b.packet_uid,b.network,b.packet_type,b.identity_version) IS NOT DISTINCT FROM
      (p.packet_uid,p.network,p.packet_type,p.identity_version)) AS verified
  FROM physical p
  LEFT JOIN fresh f ON p.observation_id=f.observation_id AND p.time=f.observed_at
  LEFT JOIN packet_store.bodies b ON b.id=p.body_id
), telemetry AS (
  SELECT encode(sha256(convert_to(concat_ws('|',s.node_id,(extract(epoch FROM s.time)*1000)::bigint,
    s.battery_mv,s.uptime_secs,s.status),'UTF8')),'hex') AS fingerprint
  FROM core.node_status_samples s
  WHERE s.time >= timestamptz 'epoch' + :started_ms * interval '1 millisecond'
    AND s.node_id IN (SELECT rx_node_id FROM arrivals)
), routes AS (
  SELECT 'lo_' || encode(sha256(convert_to('observe','UTF8') || '\x00'::bytea ||
    convert_to('live','UTF8') || '\x00'::bytea || convert_to(lower(packet_hash),'UTF8')
    || '\x00'::bytea || convert_to(lower(rx_node_id),'UTF8')), 'hex') AS job_id
  FROM arrivals WHERE path_hash_size_bytes=2
)
SELECT json_build_object(
  'ledger',(SELECT count(*) FROM fresh),
  'physical',(SELECT physical FROM packed), 'matched',(SELECT matched FROM packed),
  'referenced',(SELECT referenced FROM packed), 'resolved',(SELECT resolved FROM packed),
  'packed',(SELECT verified FROM packed), 'bodies',(SELECT bodies FROM packed),
  'guards',(SELECT count(*) FROM mesh.ingest_observation_tombstones t JOIN fresh USING(observation_id)),
  'packets',count(*), 'uids',count(DISTINCT packet_uid), 'hashes',count(DISTINCT packet_hash),
  'frames',count(raw_hex), 'receivers',count(DISTINCT rx_node_id),
  'observations',count(DISTINCT observation_id),
  'statuses',(SELECT count(*) FROM telemetry),
  'statusDigest',(SELECT encode(sha256(convert_to(coalesce(string_agg(fingerprint,'' ORDER BY
    fingerprint COLLATE "C"),''),'UTF8')),'hex') FROM telemetry),
  'paths',(SELECT count(*) FROM mesh.packet_paths p JOIN fresh f ON f.observation_id=p.observation_id
    WHERE p.time >= :'first_reception'::timestamptz),
  'facts',(SELECT count(*) FROM mesh.multibyte_path_facts p JOIN fresh f ON f.observation_id=p.observation_id),
  'links',(SELECT count(DISTINCT job_id) FROM routes JOIN ops.link_job_commits USING(job_id)
    WHERE job_type='observe' AND completed_at >= :'first_reception'::timestamptz),
  'expectedPaths',count(*) FILTER (WHERE path_hash_size_bytes=2),
  'digest',encode(sha256(convert_to(string_agg(fingerprint,'' ORDER BY fingerprint COLLATE "C"),'UTF8')),'hex')
) FROM signed_rows;
