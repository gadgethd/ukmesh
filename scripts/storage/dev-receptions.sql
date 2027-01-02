-- Compare the new, settled ledger range with actual receptions. Supply
-- -v after_seq=<last seq while writers were stopped>. Sequences can have
-- gaps and a replayed link can legitimately have an older completion.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='2min';
SET LOCAL timezone='UTC';
SET LOCAL max_parallel_workers_per_gather=0;
WITH fresh AS MATERIALIZED (
  SELECT seq,observation_id,observed_at,packet_hash,network,socket_event_id
  FROM mesh.ingest_observation_ledger
  WHERE seq > :'after_seq'::bigint AND created_at < now()-interval '30 seconds'
), arrivals AS MATERIALIZED (
  SELECT p.time,p.observation_id,p.packet_hash,p.rx_node_id,p.route_type,
         p.hop_count,p.path_hash_size_bytes AS width,p.path_hashes,
         p.is_private,p.visibility_ok
  FROM mesh.packets p JOIN fresh f ON f.observation_id=p.observation_id
    AND f.observed_at=p.time AND f.packet_hash=p.packet_hash AND f.network=p.network
  WHERE p.time BETWEEN (SELECT min(observed_at) FROM fresh) AND (SELECT max(observed_at) FROM fresh)
), routes AS (
  -- Match observedPath and linkObservationIdentity for the live generation.
  SELECT width, 'lo_' || encode(sha256(convert_to('observe','UTF8') || '\x00'::bytea ||
    convert_to('live','UTF8') || '\x00'::bytea || convert_to(lower(packet_hash),'UTF8')
    || '\x00'::bytea || convert_to(lower(rx_node_id),'UTF8')), 'hex') AS job_id
  FROM arrivals
  WHERE visibility_ok AND NOT is_private AND rx_node_id <> '' AND route_type IN (0,1)
    AND width IN (2,3) AND hop_count>0 AND cardinality(path_hashes)=hop_count
    AND hop_count*width <= 64 AND NOT EXISTS (
      SELECT FROM unnest(path_hashes) h WHERE h IS NULL OR length(h)<>2*width OR h !~ '^[a-fA-F0-9]+$')
), links AS (
  SELECT r.*,c.completed_at FROM routes r LEFT JOIN ops.link_job_commits c USING (job_id)
)
SELECT jsonb_build_object(
  'afterSeq', :'after_seq'::bigint,
  'throughSeq', (SELECT max(seq) FROM fresh),
  'ledger', (SELECT count(*) FROM fresh),
  'socketIds', (SELECT count(DISTINCT socket_event_id) FROM fresh),
  'guards', (SELECT count(*) FROM mesh.ingest_observation_tombstones JOIN fresh USING(observation_id)),
  'packets', (SELECT count(*) FROM arrivals),
  'observations', (SELECT count(DISTINCT observation_id) FROM arrivals),
  'privacyQueue', (SELECT count(*) FROM ops.privacy_rematerialization_queue WHERE status <> 'done'),
  'eligibleLinks', count(*),
  'linkKeys', count(DISTINCT job_id),
  'matchedLinks', count(completed_at),
  'previousLinks', count(*) FILTER (WHERE completed_at < (SELECT min(observed_at) FROM fresh))
) FROM links;
COMMIT;
