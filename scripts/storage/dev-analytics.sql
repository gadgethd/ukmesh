WITH packet_sample AS (
  SELECT packet_hash COLLATE "C" AS hash, time AS observed, network COLLATE "C" AS network
  FROM packets ORDER BY time, packet_hash COLLATE "C", network COLLATE "C" LIMIT 1000
), node_sample AS (
  SELECT node_id COLLATE "C" AS id, name COLLATE "C" AS name
  FROM nodes ORDER BY node_id COLLATE "C", name COLLATE "C" LIMIT 1000
)
SELECT jsonb_build_object(
  'packets', (SELECT count(*) FROM packets),
  'nodes', (SELECT count(*) FROM nodes),
  'paths', (SELECT count(*) FROM mesh.packet_paths),
  'status', (SELECT count(*) FROM core.node_status_samples),
  'neighbours', (SELECT count(*) FROM core.node_neighbor_samples),
  'facts', (SELECT count(*) FROM mesh.multibyte_path_facts),
  'ledger', (SELECT count(*) FROM mesh.ingest_observation_ledger),
  'tombstones', (SELECT count(*) FROM mesh.ingest_observation_tombstones),
  'packet_sample_sha256', (SELECT encode(sha256(convert_to(COALESCE(
    jsonb_agg(jsonb_build_array(hash, observed, network) ORDER BY observed, hash, network),
    '[]'::jsonb)::text, 'UTF8')), 'hex') FROM packet_sample),
  'node_sample_sha256', (SELECT encode(sha256(convert_to(COALESCE(
    jsonb_agg(jsonb_build_array(id, name) ORDER BY id, name),
    '[]'::jsonb)::text, 'UTF8')), 'hex') FROM node_sample)
);
