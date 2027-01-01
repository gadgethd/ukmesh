-- A short relay hash is not an endpoint identity. Keep private source packets
-- (including adverts with embedded names and GPS) out of the public feeds.
SET LOCAL lock_timeout = '3s';

CREATE OR REPLACE FUNCTION public.meshcore_path_matches_private(
  input_network text, input_rx_node_id text, input_src_node_id text,
  input_path_hashes text[], input_path_hash_size_bytes integer
) RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT EXISTS (
    SELECT 1 FROM core.private_node_prefixes p
     WHERE p.node_id IN (input_src_node_id, input_rx_node_id)
       AND (p.network = input_network OR (
         p.network IN ('ukmesh','teesside','northeast')
         AND input_network IN ('ukmesh','teesside','northeast')))
  )
$$;

CREATE OR REPLACE FUNCTION public.classify_packet_privacy()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.is_private := public.meshcore_path_matches_private(
    NEW.network, NEW.rx_node_id, NEW.src_node_id, NEW.path_hashes, NEW.path_hash_size_bytes)
    OR (NEW.packet_type IS NOT DISTINCT FROM 4 AND
        COALESCE(NEW.payload->'appData'->>'name', NEW.payload->>'name', '') LIKE '%🚫%');
  NEW.visibility_ok := NOT NEW.is_private AND public.meshcore_path_is_valid(
    NEW.path_hashes, NEW.path_hash_size_bytes) IS TRUE;
  RETURN NEW;
END $$;

-- Only a confirmed MQTT observer gets this exception. Do this before the
-- visibility lock and prefix triggers so every reader sees the same policy.
CREATE FUNCTION core.normalize_observer_marker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.name := NULLIF(btrim(replace(NEW.name,'🚫','')), '');
  RETURN NEW;
END $$;
CREATE TRIGGER nodes_observer_marker BEFORE INSERT OR UPDATE ON core.nodes
  FOR EACH ROW WHEN (NEW.last_mqtt_observer_seen_at IS NOT NULL AND NEW.name LIKE '%🚫%')
  EXECUTE FUNCTION core.normalize_observer_marker();
UPDATE core.nodes SET name = name WHERE last_mqtt_observer_seen_at IS NOT NULL AND name LIKE '%🚫%';

-- Store the point, not a seed derived from the public radio identifier.
-- A deleted/reappearing repeater or a change of GPS must not get a new draw.
CREATE TABLE core.repeater_display_points (
  source_id text PRIMARY KEY,
  display_id text UNIQUE NOT NULL,
  lat double precision NOT NULL,
  lon double precision NOT NULL
);
REVOKE ALL ON core.repeater_display_points FROM PUBLIC;

CREATE FUNCTION core.remember_repeater_point(id text, latitude double precision, longitude double precision)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  phi double precision := radians(latitude);
  bearing double precision := random() * 2 * pi();
  -- Area-uniform annulus, with a small margin for ellipsoid differences.
  arc double precision := sqrt(820.0^2 + random() * (1590.0^2 - 820.0^2)) / 6371008.8;
  dest double precision := asin(sin(phi)*cos(arc) + cos(phi)*sin(arc)*cos(bearing));
  lng double precision := longitude + degrees(atan2(sin(bearing)*sin(arc)*cos(phi), cos(arc)-sin(phi)*sin(dest)));
BEGIN
  INSERT INTO core.repeater_display_points(source_id, display_id, lat, lon)
    VALUES (id, upper(left(id,6) || left(replace(gen_random_uuid()::text || gen_random_uuid()::text,'-',''),58)),
            degrees(dest), lng - 360 * floor((lng+180)/360))
    ON CONFLICT (source_id) DO NOTHING;
END $$;
REVOKE ALL ON FUNCTION core.remember_repeater_point(text,double precision,double precision) FROM PUBLIC;

CREATE FUNCTION core.capture_repeater_point() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM core.repeater_display_points WHERE source_id=NEW.node_id) THEN
    PERFORM core.remember_repeater_point(NEW.node_id, NEW.lat, NEW.lon);
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER nodes_repeater_point AFTER INSERT OR UPDATE ON core.nodes
  FOR EACH ROW WHEN (NEW.role=2 AND NEW.name LIKE '%🚫%' AND NEW.lat BETWEEN -90 AND 90
    AND NEW.lon BETWEEN -180 AND 180 AND NOT (abs(NEW.lat)<5 AND abs(NEW.lon)<5))
  EXECUTE FUNCTION core.capture_repeater_point();

SELECT core.remember_repeater_point(node_id, lat, lon) FROM core.nodes
 WHERE role=2 AND name LIKE '%🚫%' AND lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180
   AND NOT (abs(lat)<5 AND abs(lon)<5);

-- Match the public identity projection, keeping only the radio prefix needed
-- to resolve one-, two- and three-byte hops. Never publish a real key, name,
-- height, hardware, alias, or original coordinate in a display row.
CREATE VIEW core.public_repeater_masks AS
SELECT d.display_id AS node_id, 'Private'::text AS name, d.lat, d.lon,
       n.last_seen, n.is_online, NULL::text AS hardware_model, NULL::text AS firmware_version,
       NULL::text AS public_key, NULL::timestamptz AS created_at, NULL::text AS iata,
       2 AS role, 0 AS advert_count, NULL::integer AS elevation_m, n.network,
       NULL::timestamptz AS last_predicted_online_at, n.last_path_evidence_at,
       NULL::timestamptz AS last_mqtt_observer_seen_at, NULL::timestamptz AS last_rx_at,
       n.last_status_at, NULL::text AS observer_iata, ARRAY[]::text[] AS identity_source_ids,
       1 AS identity_member_count
  FROM core.repeater_display_points d JOIN core.nodes n ON n.node_id=d.source_id
 WHERE n.role=2 AND n.name LIKE '%🚫%' AND n.last_mqtt_observer_seen_at IS NULL
   AND NOT EXISTS (SELECT 1 FROM core.node_map_suppressions s WHERE s.node_id=n.node_id)
   AND n.lat BETWEEN -90 AND 90 AND n.lon BETWEEN -180 AND 180
   AND NOT (abs(n.lat)<5 AND abs(n.lon)<5)
   AND (sin(radians(n.lat-d.lat)/2)^2 + cos(radians(n.lat))*cos(radians(d.lat))*
        sin(radians(n.lon-d.lon)/2)^2) >= sin(805.0/12742017.6)^2;

CREATE VIEW core.public_path_nodes AS
  SELECT node_id,name,lat,lon,iata,role,elevation_m,last_seen,network
    FROM core.nodes WHERE name IS NULL OR name NOT LIKE '%🚫%'
  UNION ALL
  SELECT node_id,name,lat,lon,iata,role,elevation_m,last_seen,network
    FROM core.public_repeater_masks;

GRANT SELECT ON core.public_repeater_masks, core.public_path_nodes TO meshcore_api, meshcore_worker;
