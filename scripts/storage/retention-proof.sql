-- Exercise the installed worker's 30-day prune on a disposable compact
-- restore. Hold the same cutoff throughout and roll the entire test back.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL timezone='UTC';
SET LOCAL statement_timeout='10min';
SET LOCAL max_parallel_workers_per_gather=0;
SET LOCAL work_mem='32MB';
DO $$
BEGIN
  IF current_database() !~ '^storage_restore_[a-z0-9_]{1,30}$'
     OR EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled)
     OR NOT EXISTS (SELECT FROM packet_store.cutover)
     OR NOT EXISTS (SELECT FROM timescaledb_information.jobs WHERE proc_name='policy_retention'
          AND hypertable_schema='packet_store' AND hypertable_name='packets'
          AND (config->>'drop_after')::interval=interval '30 days')
     OR EXISTS (SELECT FROM timescaledb_information.jobs WHERE proc_name='policy_retention'
          AND hypertable_schema='mesh' AND hypertable_name='packet_paths')
  THEN RAISE EXCEPTION 'expected frozen compact restore with reviewed retention settings'; END IF;
END $$;

-- Literal hour bounds prune compressed chunks. Keep one count and one
-- ordered multiset digest per window instead of millions of temporary rows.
CREATE FUNCTION pg_temp.protected_rows()
RETURNS TABLE(relation text,bucket timestamptz,n bigint,digest bytea)
LANGUAGE plpgsql AS $proof$
DECLARE
  item record;
  first_time timestamptz;
  hour_start timestamptz;
BEGIN
  FOR item IN SELECT * FROM (VALUES
    ('packets','mesh.packets','packet_store.packets','time',now()-interval '30 days'),
    ('paths','mesh.packet_paths','mesh.packet_paths','time','-infinity'::timestamptz),
    ('facts','mesh.multibyte_path_facts','mesh.multibyte_path_facts','observed_at','-infinity'::timestamptz)
  ) v(label,logical_table,physical_table,clock_column,cutoff)
  LOOP
    RAISE NOTICE 'Comparing %',item.label;
    FOR hour_start IN EXECUTE format(
      'SELECT DISTINCT date_trunc(''hour'',%1$I) FROM %2$s WHERE %1$I >= %3$L ORDER BY 1',
      item.clock_column,item.physical_table,item.cutoff)
    LOOP
      first_time:=greatest(hour_start,item.cutoff);
      RETURN QUERY EXECUTE format($sample$
        SELECT %1$L::text,%2$L::timestamptz,count(*),
          sha256(string_agg(h,''::bytea ORDER BY h))
        FROM (SELECT sha256(record_send(p)) AS h FROM %3$s p
          WHERE p.%4$I>=%5$L AND p.%4$I<%6$L) records
      $sample$,item.label,hour_start,item.logical_table,item.clock_column,first_time,hour_start+interval '1 hour');
    END LOOP;
  END LOOP;
END $proof$;
CREATE TEMP TABLE protected_before AS SELECT * FROM pg_temp.protected_rows();
CREATE TEMP TABLE inventory AS SELECT
  (SELECT count(*) FROM packet_store.packets WHERE time<now()-interval '30 days') AS expired,
  (SELECT count(*) FROM packet_store.bodies) AS bodies,
  (SELECT count(*) FROM mesh.ingest_observation_tombstones) AS guards;

SET LOCAL ROLE meshcore_worker;
SELECT ops.prune_expired_hypertable('mesh.packets', interval '30 days') AS boundary_rows \gset
RESET ROLE;
DO $$
BEGIN
  IF EXISTS (SELECT FROM packet_store.packets WHERE time<now()-interval '30 days')
    THEN RAISE EXCEPTION 'expired packets remain'; END IF;
  -- The application caps body cleanup at 25,000 rows per invocation.
  FOR i IN 1..(SELECT (bodies/25000+1)::integer FROM inventory) LOOP
    EXIT WHEN NOT EXISTS (SELECT FROM packet_store.bodies WHERE last_observed<now()-interval '30 days');
    CALL packet_store.expire_bodies(NULL,NULL);
  END LOOP;
  IF EXISTS (SELECT FROM packet_store.bodies WHERE last_observed<now()-interval '30 days')
     OR (SELECT count(*) FROM mesh.ingest_observation_tombstones)<>(SELECT guards FROM inventory)
     OR EXISTS (SELECT FROM packet_store.packets p LEFT JOIN packet_store.bodies b ON b.id=p.body_id
                WHERE p.body_id IS NOT NULL AND (b.id IS NULL OR b.last_observed<p.time))
  THEN RAISE EXCEPTION 'body or replay guard mismatch'; END IF;
END $$;
CREATE TEMP TABLE protected_after AS SELECT * FROM pg_temp.protected_rows();
DO $$
BEGIN
  IF (SELECT count(*) FROM protected_before)<>(SELECT count(*) FROM protected_after)
     OR EXISTS (TABLE protected_before EXCEPT ALL TABLE protected_after)
  THEN RAISE EXCEPTION 'retained packet, path or path fact changed'; END IF;
END $$;
SELECT json_build_object('cutoff',now()-interval '30 days','expired',expired,'boundaryRows',:boundary_rows,
  'releasedBodies',bodies-(SELECT count(*) FROM packet_store.bodies),'guards',guards,
  'preserved',(SELECT json_object_agg(relation,n) FROM
    (SELECT relation,sum(n) n FROM protected_after GROUP BY relation) kept))
FROM inventory;
ROLLBACK;
