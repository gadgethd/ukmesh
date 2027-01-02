-- Closed-day summaries contain counts, never coordinates, topics, content,
-- observer identifiers or paths. Installation and seeding are opt-in.
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='30s';

CREATE TABLE analytics.path_days (
  day date PRIMARY KEY,
  generation bigint,
  by_network jsonb,
  refreshed_at timestamptz,
  CHECK ((generation IS NULL)=(by_network IS NULL))
);
REVOKE ALL ON analytics.path_days FROM PUBLIC,meshcore_api,meshcore_worker,meshcore_ingest;

-- The same materialisation and queue gates as publicPacketPrivacySql. If
-- even one endpoint needs reclassification, use the original scoped SQL.
CREATE VIEW analytics.visible_path_days WITH (security_barrier=true) AS
  SELECT d.day,d.generation,d.by_network
    FROM analytics.path_days d
    JOIN ops.public_visibility_state v ON v.singleton AND v.generation=d.generation
    JOIN ops.packet_visibility_materialization_state p ON p.singleton AND p.visibility_generation=v.generation
   WHERE NOT EXISTS (SELECT FROM ops.privacy_rematerialization_queue r
                     WHERE r.target='packets' AND r.status IN ('pending','processing','failed'));
GRANT SELECT ON analytics.visible_path_days TO meshcore_api,meshcore_worker;

CREATE FUNCTION packet_store.invalidate_path_day() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE old_day date;
        new_day date;
BEGIN
  IF TG_OP='TRUNCATE' THEN DELETE FROM analytics.path_days; RETURN NULL; END IF;
  IF TG_OP<>'INSERT' THEN old_day:=(OLD.observed_at AT TIME ZONE 'UTC')::date; END IF;
  IF TG_OP<>'DELETE' THEN new_day:=(NEW.observed_at AT TIME ZONE 'UTC')::date; END IF;
  -- Lock a pending day as well. A concurrent refresh either sees this commit
  -- or publishes first and is invalidated by this write. No hot counter.
  INSERT INTO analytics.path_days AS d(day)
    SELECT DISTINCT value FROM unnest(ARRAY[old_day,new_day]) value WHERE value IS NOT NULL ORDER BY value
    ON CONFLICT(day) DO UPDATE SET generation=NULL,by_network=NULL,refreshed_at=NULL
    WHERE d.generation IS NOT NULL;
  RETURN NULL;
END $$;

CREATE FUNCTION packet_store.enable_path_days() RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
  IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid='mesh.multibyte_path_facts'::regclass
             AND tgname='invalidate_path_day') THEN RETURN; END IF;
  CREATE TRIGGER invalidate_path_day AFTER INSERT OR DELETE OR UPDATE OF observed_at,network,topic,topic_prefix,
    visibility_ok,is_private,visibility_generation,fully_decoded ON mesh.multibyte_path_facts
    FOR EACH ROW EXECUTE FUNCTION packet_store.invalidate_path_day();
  CREATE TRIGGER reset_path_days AFTER TRUNCATE ON mesh.multibyte_path_facts
    FOR EACH STATEMENT EXECUTE FUNCTION packet_store.invalidate_path_day();
END $$;

CREATE FUNCTION packet_store.refresh_path_day() RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
  selected_day date;
  first_at timestamptz;
  current_generation bigint;
  summary jsonb;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' OR
    (SELECT count(*) FROM pg_trigger WHERE tgrelid='mesh.multibyte_path_facts'::regclass
      AND tgname IN ('invalidate_path_day','reset_path_days') AND tgenabled='O') <> 2 THEN
    RAISE EXCEPTION 'path day refresh requires active invalidation and read committed';
  END IF;
  SELECT generation INTO STRICT current_generation FROM ops.public_visibility_state WHERE singleton;
  SELECT day INTO selected_day FROM analytics.path_days
    WHERE day < (now() AT TIME ZONE 'UTC')::date AND generation IS DISTINCT FROM current_generation
    ORDER BY day DESC LIMIT 1 FOR UPDATE SKIP LOCKED;
  IF NOT FOUND THEN RETURN 0; END IF;
  first_at:=selected_day::timestamp AT TIME ZONE 'UTC';
  SELECT coalesce(jsonb_object_agg(network,jsonb_build_array(total,decoded)),'{}'::jsonb) INTO summary
    FROM (
      SELECT f.network,count(*) AS total,count(*) FILTER(WHERE f.fully_decoded IS TRUE) AS decoded
      FROM mesh.multibyte_path_facts f
      WHERE f.observed_at>=first_at AND f.observed_at<first_at+interval '24 hours'
        AND f.visibility_generation=current_generation AND f.visibility_ok IS TRUE AND f.is_private IS NOT TRUE
        AND f.network <> 'test'
        AND coalesce(nullif(f.topic_prefix,''),split_part(f.topic,'/',1)) <> 'meshcore-test'
      GROUP BY f.network
    ) AS counts;
  UPDATE analytics.path_days SET by_network=summary,generation=current_generation,refreshed_at=clock_timestamp()
    WHERE day=selected_day;
  RETURN 1;
END $$;

CREATE PROCEDURE packet_store.refresh_path_history(job_id integer, config jsonb)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET lock_timeout='2s' AS $$
BEGIN
  IF pg_try_advisory_xact_lock(hashtext('ukmesh:storage-maintenance')) THEN
    PERFORM packet_store.refresh_path_day();
  END IF;
END $$;
REVOKE ALL ON FUNCTION packet_store.invalidate_path_day(),packet_store.enable_path_days(),
  packet_store.refresh_path_day() FROM PUBLIC;
REVOKE ALL ON PROCEDURE packet_store.refresh_path_history(integer,jsonb) FROM PUBLIC;
