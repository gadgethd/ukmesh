-- Use the same populated anchor on both layouts. No hash or payload is
-- printed. Include all dates in the lookup to exercise compressed history.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL timezone='UTC';
SET LOCAL statement_timeout='180s';
SET LOCAL search_path=pg_catalog,mesh,public,pg_temp;
CREATE TEMP TABLE keys_for_probe ON COMMIT DROP AS
  SELECT array_agg(packet_hash ORDER BY packet_hash) AS hashes FROM (
    SELECT packet_hash FROM mesh.packets
    WHERE time <= :'as_of'::timestamptz AND time > :'as_of'::timestamptz - interval '24 hours'
      AND network='ukmesh' AND packet_type=5 AND packet_hash IS NOT NULL
    GROUP BY packet_hash ORDER BY packet_hash LIMIT 30
  ) sample;
-- Literal arrays allow the planner to see the same constants as a parameterized
-- application query with a custom plan.
SELECT hashes::text AS hashes FROM keys_for_probe \gset
\timing on
CREATE TEMP TABLE reference_matches ON COMMIT DROP AS
  SELECT record_send(p) AS row_bytes FROM mesh.packets p
  WHERE p.network='ukmesh' AND p.packet_type=5 AND p.packet_hash=ANY(:'hashes'::text[]);
CREATE TEMP TABLE lookup_matches ON COMMIT DROP AS
  SELECT record_send(p) AS row_bytes FROM mesh.packets_by_hash(:'hashes'::text[]) p
  WHERE p.network='ukmesh' AND p.packet_type=5;
\timing off
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM reference_matches)
     OR (SELECT count(*) FROM reference_matches) <> (SELECT count(*) FROM lookup_matches)
     OR EXISTS (SELECT * FROM reference_matches EXCEPT ALL SELECT * FROM lookup_matches)
  THEN RAISE EXCEPTION 'packet hash search differs or reference is empty'; END IF;
END $$;
SELECT json_build_object('keys', (SELECT cardinality(hashes) FROM keys_for_probe),
                         'matches', count(*),
                         'digest', encode(sha256(string_agg(digest,''::bytea ORDER BY digest)), 'hex'))
  FROM (SELECT sha256(row_bytes) AS digest FROM lookup_matches) d;
ROLLBACK;
