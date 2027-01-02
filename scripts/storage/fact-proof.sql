-- Fingerprint every pre-existing field, resolving any compact arrays first.
-- Physical representation and nullable, non-public columns are kept separate.
\set ON_ERROR_STOP on
\if :{?before}
\else
  \set before infinity
\endif
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL timezone='UTC';
SET LOCAL statement_timeout='5min';
WITH facts AS (
  SELECT f.observation_id, f.observed_at, f.packet_hash, f.network, f.rx_node_id, f.src_node_id,
         f.topic, f.topic_prefix, f.path_hashes, f.path_hash_size_bytes, f.visibility_ok, f.is_private,
         f.visibility_generation, f.fully_decoded, f.decoded_hops, f.decoded_path, d.decoded_node_ids,
         f.created_at, f.updated_at
    FROM mesh.multibyte_path_facts f JOIN analytics.decoded_multibyte_paths d USING (observation_id)
    WHERE f.observed_at<:'before'::timestamptz
)
SELECT count(*),count(decoded_node_ids),
  encode(sha256(string_agg(sha256(record_send(f)),''::bytea ORDER BY f.observation_id)),'hex')
  FROM facts f;
COMMIT;
