-- 169: make the expiry prune survive lock contention on the boundary chunk.
--
-- ops.prune_expired_hypertable must take AccessExclusive on the chunk that
-- straddles the retention cutoff, while the 30-day visibility scan and the WS
-- journal hold AccessShare on it. The health worker calls this every 5 minutes
-- with PGOPTIONS=-c lock_timeout=3000, so a collision aborted the whole snapshot
-- and produced a WorkerTaskFailures episode (success/failure was about 60/44 a
-- day) even though the prune itself is idempotent.
--
--   1. SET lock_timeout TO '60s' on the function, so the prune waits past a
--      short reader regardless of the caller's session setting.
--   2. pg_try_advisory_xact_lock: two concurrent prunes deadlock on the
--      chunk/hypertable lock order (AccessExclusive chunk vs AccessShare
--      hypertable), so the second caller skips this cycle instead.
--   3. lock_not_available on the decompress returns -1 (skipped) rather than
--      raising, so a long-lived reader costs a retry, not a failed snapshot.
--
-- Applied live on the Projects VPS 2026-12-13; this file keeps the definition
-- reproducible for a fresh deploy. Return values: -1 locked out (retry next
-- cycle), 0 nothing expired, otherwise the number of deleted rows.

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
    target_schema := 'mesh'; target_name := 'packets';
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
  IF NOT FOUND THEN RETURN 0; END IF;

  -- Identifiers come only from the registered target's extension catalog;
  -- neither the caller nor a writable search_path can choose another object.
  EXECUTE format('SELECT EXISTS (SELECT FROM %I.%I WHERE time < now() - $1)',
    boundary.chunk_schema, boundary.chunk_name) INTO expired USING retention;
  IF NOT expired THEN RETURN 0; END IF;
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
  RETURN affected;
END
$function$;
