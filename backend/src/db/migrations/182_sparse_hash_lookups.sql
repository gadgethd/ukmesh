-- A disjunction between an exceptional text spelling and the binary UID
-- prevents compressed chunks from using the sparse packet_uid index. Keep
-- the two paths independent. Only noncanonical spellings need a directory.
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';

CREATE TABLE packet_store.hash_aliases (
  fingerprint bytea PRIMARY KEY CHECK (octet_length(fingerprint)=32),
  last_observed timestamptz NOT NULL
);
CREATE INDEX hash_aliases_expiry ON packet_store.hash_aliases(last_observed);
REVOKE ALL ON packet_store.hash_aliases FROM PUBLIC;

CREATE FUNCTION packet_store.note_hash_alias() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
  INSERT INTO packet_store.hash_aliases AS a(fingerprint,last_observed)
  VALUES (sha256(convert_to(packet_store.unpack_hex(NEW.hash_bytes),'UTF8')),NEW.time)
  ON CONFLICT(fingerprint) DO UPDATE SET last_observed=excluded.last_observed
    WHERE a.last_observed<excluded.last_observed;
  RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION packet_store.note_hash_alias() FROM PUBLIC;

-- Take the write fence before seeding an already active compact store.
-- A staged copy and subsequent late writes pass through the same trigger.
LOCK TABLE packet_store.packets IN SHARE ROW EXCLUSIVE MODE;
CREATE TRIGGER packets_note_hash_alias
  AFTER INSERT OR UPDATE OF hash_bytes,time ON packet_store.packets
  FOR EACH ROW WHEN (NEW.hash_bytes IS NOT NULL)
  EXECUTE FUNCTION packet_store.note_hash_alias();
INSERT INTO packet_store.hash_aliases(fingerprint,last_observed)
  SELECT sha256(convert_to(packet_store.unpack_hex(hash_bytes),'UTF8')),max(time)
  FROM packet_store.packets WHERE hash_bytes IS NOT NULL GROUP BY 1;

-- The zero-length sentinel keeps the original table's indexed text lookup
-- active until the verified switch commits. Do not expose staged keys.
CREATE VIEW mesh.packet_alias_keys AS
  SELECT fingerprint FROM packet_store.hash_aliases WHERE EXISTS (SELECT FROM packet_store.cutover)
  UNION ALL
  SELECT ''::bytea WHERE NOT EXISTS (SELECT FROM packet_store.cutover);
REVOKE ALL ON mesh.packet_alias_keys FROM PUBLIC;
GRANT SELECT ON mesh.packet_alias_keys TO meshcore_api,meshcore_worker,meshcore_ingest;

-- The directory is only a negative filter. A collision or stale entry may
-- cost an extra lookup. Exact equality and the mutually exclusive branches
-- preserve every reception, also for short hashes and repeated arguments.
CREATE OR REPLACE FUNCTION mesh.packets_by_hash(hashes text[]) RETURNS SETOF packet_store.read_packets
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix, iata, packet_type, route_type,
       hop_count, rssi, snr, payload, companion_sender, raw_hex, advert_count, path_hashes, path_hash_size_bytes,
       network, transport_codes, region_scope, is_private, visibility_ok, observation_id, packet_uid,
       identity_version, identity_provenance, frame_dest_hash, frame_source_hash, frame_sender_public_key,
       frame_payload_version, frame_ciphertext_bytes
    FROM mesh.packets_search
   WHERE NOT hash_override AND packet_uid = ANY(packet_store.lookup_uids(hashes))
  UNION ALL
  SELECT time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix, iata, packet_type, route_type,
       hop_count, rssi, snr, payload, companion_sender, raw_hex, advert_count, path_hashes, path_hash_size_bytes,
       network, transport_codes, region_scope, is_private, visibility_ok, observation_id, packet_uid,
       identity_version, identity_provenance, frame_dest_hash, frame_source_hash, frame_sender_public_key,
       frame_payload_version, frame_ciphertext_bytes
    FROM mesh.packets_search
   WHERE hash_override AND packet_hash = ANY(hashes)
     AND EXISTS (
       SELECT FROM mesh.packet_alias_keys k
       WHERE k.fingerprint=ANY(ARRAY(
         SELECT ''::bytea UNION ALL SELECT sha256(convert_to(h,'UTF8')) FROM unnest(hashes) AS h
       ))
     )
$$;

-- Chunk expiry bypasses DELETE triggers. The same conservative cutoff and
-- no-wait fence as the shared bodies protect late and concurrent arrivals.
CREATE OR REPLACE PROCEDURE packet_store.expire_bodies(job_id integer, config jsonb)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
  cutoff timestamptz := now() - interval '30 days';
  oldest timestamptz;
BEGIN
  IF NOT EXISTS (SELECT FROM packet_store.cutover) OR (
    NOT EXISTS (SELECT FROM packet_store.bodies WHERE last_observed<cutoff)
    AND NOT EXISTS (SELECT FROM packet_store.hash_aliases WHERE last_observed<cutoff)
  ) THEN RETURN; END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'packet content cleanup requires read committed';
  END IF;
  BEGIN
    LOCK TABLE packet_store.bodies, packet_store.hash_aliases IN SHARE ROW EXCLUSIVE MODE NOWAIT;
  EXCEPTION WHEN lock_not_available THEN RETURN;
  END;
  SELECT time INTO oldest FROM packet_store.packets ORDER BY time LIMIT 1;
  DELETE FROM packet_store.bodies WHERE id IN (
    SELECT id FROM packet_store.bodies
      WHERE last_observed < least(cutoff,oldest)
      ORDER BY last_observed LIMIT 25000
  );
  DELETE FROM packet_store.hash_aliases WHERE fingerprint IN (
    SELECT fingerprint FROM packet_store.hash_aliases
      WHERE last_observed < least(cutoff,oldest)
      ORDER BY last_observed LIMIT 25000
  );
END $$;
