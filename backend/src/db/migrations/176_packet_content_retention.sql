-- drop_chunks does not fire row DELETE triggers. Reclaim shared contents only
-- behind BOTH the hard age boundary and the oldest still-retained reception.
-- last_observed is monotone, including for out-of-order writers.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

CREATE PROCEDURE packet_store.expire_bodies(job_id integer, config jsonb)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
  cutoff timestamptz := now() - interval '30 days';
  oldest timestamptz;
BEGIN
  IF NOT EXISTS (SELECT FROM packet_store.cutover)
    OR NOT EXISTS (SELECT FROM packet_store.bodies WHERE last_observed<cutoff) THEN RETURN; END IF;
  -- A late insert always takes RowExclusive on bodies before using an id.
  -- Skip a busy pass. Never delete between its lookup and its packet INSERT.
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'packet content cleanup requires read committed';
  END IF;
  BEGIN
    LOCK TABLE packet_store.bodies IN SHARE ROW EXCLUSIVE MODE NOWAIT;
  EXCEPTION WHEN lock_not_available THEN RETURN;
  END;
  SELECT time INTO oldest FROM packet_store.packets ORDER BY time LIMIT 1;
  DELETE FROM packet_store.bodies WHERE id IN (
    SELECT id FROM packet_store.bodies
      WHERE last_observed < least(cutoff,oldest)
      ORDER BY last_observed LIMIT 25000
  );
END $$;
REVOKE ALL ON PROCEDURE packet_store.expire_bodies(integer,jsonb) FROM PUBLIC;

-- Retain 169's restricted owner capability and lock handling. A compact
-- install keeps mesh.packets as the worker-facing name.
CREATE OR REPLACE FUNCTION ops.prune_expired_hypertable(target regclass, retention interval)
 RETURNS bigint
 LANGUAGE plpgsql
 SECURITY DEFINER
 SET search_path TO 'pg_catalog'
 SET lock_timeout TO '60s'
AS $function$
DECLARE
  target_schema text;
  target_name text;
  boundary record;
  expired boolean;
  affected bigint := 0;
BEGIN
  -- Serialize concurrent prunes: two callers deadlock on the chunk/hypertable
  -- lock order (AccessExclusive chunk vs AccessShare hypertable). Skipping is
  -- safe - the prune is idempotent and the next snapshot retries.
  IF NOT pg_try_advisory_xact_lock(hashtext('ops.prune_expired_hypertable')) THEN
    RETURN 0;
  END IF;
  -- Interval comparison treats one month as30days, while timestamp subtraction
  -- follows the calendar. These policies use day/time durations, so reject
  -- calendar components and compare their actual cutoff as well.
  IF target IS NULL OR retention IS NULL
    OR extract(year FROM retention) <> 0 OR extract(month FROM retention) <> 0
    OR retention < interval '30 days'
    OR now() - retention > now() - interval '30 days' THEN
    RAISE EXCEPTION 'Unsupported automatic retention policy' USING ERRCODE = '42501';
  END IF;
  IF target = 'mesh.packets'::regclass THEN
    target_name := 'packets';
    IF EXISTS (SELECT FROM packet_store.cutover) THEN
      target_schema := 'packet_store';
      target := 'packet_store.packets'::regclass;
    ELSE
      target_schema := 'mesh';
    END IF;
  ELSIF target = 'core.node_status_samples'::regclass THEN
    target_schema := 'core'; target_name := 'node_status_samples';
  ELSE
    RAISE EXCEPTION 'Unsupported automatic retention relation' USING ERRCODE = '42501';
  END IF;
  IF NOT EXISTS (SELECT FROM timescaledb_information.hypertables
    WHERE hypertable_schema = target_schema AND hypertable_name = target_name) THEN
    RAISE EXCEPTION 'Automatic retention requires a registered hypertable' USING ERRCODE = '42809';
  END IF;

  PERFORM public.drop_chunks(target, older_than => retention);
  SELECT chunk_schema, chunk_name, is_compressed INTO boundary
    FROM timescaledb_information.chunks
    WHERE hypertable_schema = target_schema AND hypertable_name = target_name
      AND range_end > now() - retention
    ORDER BY range_end ASC LIMIT 1;
  IF NOT FOUND THEN
    IF target_schema='packet_store' THEN CALL packet_store.expire_bodies(NULL,NULL); END IF;
    RETURN 0;
  END IF;

  -- Identifiers come only from the registered target's extension catalog;
  -- neither the caller nor a writable search_path can choose another object.
  EXECUTE format('SELECT EXISTS (SELECT FROM %I.%I WHERE time < now() - $1)',
    boundary.chunk_schema, boundary.chunk_name) INTO expired USING retention;
  IF NOT expired THEN
    IF target_schema='packet_store' THEN CALL packet_store.expire_bodies(NULL,NULL); END IF;
    RETURN 0;
  END IF;
  BEGIN
    PERFORM public.decompress_chunk(
      format('%I.%I', boundary.chunk_schema, boundary.chunk_name)::regclass,
      if_compressed => true);
  EXCEPTION WHEN lock_not_available THEN
    -- A long-lived reader (30-day visibility scan, WS journal replay) holds the
    -- boundary chunk. Skip this cycle instead of failing the health snapshot;
    -- the next snapshot retries and the prune is idempotent.
    RETURN -1;
  END;
  EXECUTE format('DELETE FROM %I.%I WHERE time < now() - $1',
    boundary.chunk_schema, boundary.chunk_name) USING retention;
  GET DIAGNOSTICS affected = ROW_COUNT;
  IF boundary.is_compressed THEN
    PERFORM public.compress_chunk(
      format('%I.%I', boundary.chunk_schema, boundary.chunk_name)::regclass,
      if_not_compressed => true);
  END IF;
  IF target_schema='packet_store' THEN CALL packet_store.expire_bodies(NULL,NULL); END IF;
  RETURN affected;
END
$function$;
