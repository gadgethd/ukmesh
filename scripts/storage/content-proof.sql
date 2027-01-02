-- Run in a fresh psql -XqAt -v ON_ERROR_STOP=1 session. The only writes
-- are small session-local tables. Keep one consistent read snapshot and
-- materialize at most one hour of record hashes per statement. The final
-- digest includes duplicates, NULLs and every observation-specific field.
-- For a still-ingesting pair use the same exclusive UTC cutoff in both
-- sessions, e.g. -v before=2027-01-02T00:00:00Z. Omit it for the full copy.
\set ON_ERROR_STOP on
\if :{?before}
\else
  \set before infinity
\endif
CREATE TEMP TABLE proof_windows (relation text, bucket timestamptz);
CREATE TEMP TABLE proof_hours (relation text, bucket timestamptz, n bigint, digest bytea);
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL timezone = 'UTC';
SET LOCAL statement_timeout = '5min';
SET LOCAL max_parallel_workers_per_gather = 0;
SELECT format($enumerate$
  INSERT INTO pg_temp.proof_windows
  SELECT DISTINCT %L, date_bin('1 hour',time,'2000-01-01 00:00Z') FROM %s WHERE time<%L::timestamptz;
$enumerate$,relation,relation,:'before')
FROM (VALUES ('mesh.packets'),('mesh.packet_paths'),('core.node_status_samples'),('core.node_neighbor_samples')) AS t(relation)
\gexec
SELECT format($proof$
    INSERT INTO pg_temp.proof_hours
    SELECT %L, %L, count(*), sha256(string_agg(digest,''::bytea ORDER BY digest))
    FROM (SELECT sha256(record_send(p)) AS digest FROM %s p
      WHERE p.time >= %L AND p.time < %L) AS records;
$proof$, relation, bucket, relation, bucket, least(bucket+interval '1 hour',:'before'::timestamptz))
FROM pg_temp.proof_windows ORDER BY relation,bucket
\gexec
SELECT t.relation, coalesce(sum(n),0),
       encode(sha256(coalesce(string_agg(digest,''::bytea ORDER BY bucket),''::bytea)),'hex')
FROM (VALUES ('mesh.packets'),('mesh.packet_paths'),('core.node_status_samples'),('core.node_neighbor_samples')) AS t(relation)
LEFT JOIN pg_temp.proof_hours USING (relation)
GROUP BY t.relation ORDER BY t.relation;
COMMIT;
