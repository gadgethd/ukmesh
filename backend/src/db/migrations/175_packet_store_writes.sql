-- Functions used by the explicit cutover. No writer changes until then.
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='30s';

CREATE FUNCTION packet_store.node_key(value text) RETURNS integer
LANGUAGE plpgsql STRICT SET search_path=pg_catalog,pg_temp AS $$
DECLARE key integer;
BEGIN
  SELECT id INTO key FROM packet_store.nodes WHERE node_id=value;
  IF FOUND THEN RETURN key; END IF;
  INSERT INTO packet_store.nodes(node_id) VALUES (value)
    ON CONFLICT (node_id) DO NOTHING RETURNING id INTO key;
  IF NOT FOUND THEN SELECT id INTO STRICT key FROM packet_store.nodes WHERE node_id=value; END IF;
  RETURN key;
END $$;

CREATE FUNCTION packet_store.topic_key(value text) RETURNS integer
LANGUAGE plpgsql STRICT SET search_path=pg_catalog,pg_temp AS $$
DECLARE key integer;
BEGIN
  SELECT id INTO key FROM packet_store.topics WHERE topic=value;
  IF FOUND THEN RETURN key; END IF;
  INSERT INTO packet_store.topics(topic) VALUES (value)
    ON CONFLICT (topic) DO NOTHING RETURNING id INTO key;
  IF NOT FOUND THEN SELECT id INTO STRICT key FROM packet_store.topics WHERE topic=value; END IF;
  RETURN key;
END $$;

-- Equality is intentionally stricter than JSONB numeric equivalence. Preserve
-- even 1.0 versus 1.00 where a client reads the serialized payload.
CREATE FUNCTION packet_store.body_key(p packet_store.read_packets) RETURNS bigint
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
  digest bytea := packet_store.fingerprint(p.network,p.packet_uid,p.identity_version,p.packet_type,p.payload);
  key bigint;
BEGIN
  IF digest IS NULL THEN RETURN NULL; END IF;
  INSERT INTO packet_store.bodies AS b
    (fingerprint,network,packet_uid,identity_version,packet_type,payload,last_observed)
  VALUES (digest,p.network,p.packet_uid,p.identity_version,p.packet_type,p.payload,p.time)
  ON CONFLICT (fingerprint) DO UPDATE SET last_observed=excluded.last_observed
    WHERE b.last_observed < excluded.last_observed
      AND b.network=excluded.network AND b.packet_uid=excluded.packet_uid
      AND b.identity_version=excluded.identity_version AND b.packet_type=excluded.packet_type
      AND b.payload::text COLLATE "C"=excluded.payload::text
  RETURNING id INTO key;
  -- A late or simultaneous arrival need not rewrite a shared body and all
  -- its indexes. ON CONFLICT locked the candidate even if WHERE was false.
  -- Recheck the exact content here too. A genuine collision stays inline.
  IF NOT FOUND THEN
    SELECT id INTO key FROM packet_store.bodies b
      WHERE b.fingerprint=digest AND b.last_observed>=p.time AND b.network=p.network
        AND b.packet_uid=p.packet_uid AND b.identity_version=p.identity_version
        AND b.packet_type=p.packet_type AND b.payload::text COLLATE "C"=p.payload::text;
  END IF;
  RETURN key;
END $$;

CREATE FUNCTION packet_store.write_packet() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE key bigint;
BEGIN
  IF TG_TABLE_SCHEMA <> 'mesh' OR TG_TABLE_NAME <> 'packets' THEN
    RAISE EXCEPTION 'unexpected packet writer';
  END IF;
  IF TG_OP <> 'INSERT' THEN
    -- Null observation IDs are possible in legacy history, but are not
    -- unambiguous row locators. Bulk maintenance uses the base relation.
    IF OLD.observation_id IS NULL THEN RAISE EXCEPTION 'packet has no row locator'; END IF;
    IF TG_OP = 'UPDATE' AND NEW.payload::text COLLATE "C" IS NOT DISTINCT FROM OLD.payload::text
      AND (to_jsonb(NEW) - ARRAY['is_private','visibility_ok','frame_dest_hash',
      'frame_source_hash','frame_sender_public_key','frame_payload_version','frame_ciphertext_bytes',
      'transport_codes','region_scope']) IS NOT DISTINCT FROM (to_jsonb(OLD) - ARRAY['is_private',
      'visibility_ok','frame_dest_hash','frame_source_hash','frame_sender_public_key',
      'frame_payload_version','frame_ciphertext_bytes','transport_codes','region_scope']) THEN
      UPDATE packet_store.packets SET is_private=NEW.is_private, visibility_ok=NEW.visibility_ok,
        frame_dest_hash=NEW.frame_dest_hash, frame_source_hash=NEW.frame_source_hash,
        frame_sender_public_key=NEW.frame_sender_public_key, frame_payload_version=NEW.frame_payload_version,
        frame_ciphertext_bytes=NEW.frame_ciphertext_bytes,
        transport_codes=NEW.transport_codes, region_scope=NEW.region_scope
      WHERE time=OLD.time AND observation_id=OLD.observation_id;
      IF NOT FOUND THEN RETURN NULL; END IF;
      RETURN NEW;
    END IF;
    DELETE FROM packet_store.packets WHERE time=OLD.time AND observation_id=OLD.observation_id;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
  END IF;

  IF NEW.packet_hash IS NULL OR NEW.topic IS NULL THEN
    RAISE EXCEPTION 'missing packet hash or MQTT topic' USING ERRCODE='23502';
  END IF;
  key := packet_store.body_key(ROW(NEW.*)::packet_store.read_packets);
  INSERT INTO packet_store.packets (
    time, observation_id, body_id, rx_id, src_id, topic_id, packet_type, route_type, hop_count, rssi, snr,
    advert_count, path_hash_size_bytes, frame_ciphertext_bytes, frame_payload_version,
    is_private, visibility_ok, network, topic_prefix, iata, hash_bytes, packet_uid, identity_version,
    identity_provenance, inline_payload, companion_sender, raw_frame, path_hashes, transport_codes,
    region_scope, frame_dest_hash, frame_source_hash, frame_sender_public_key
  ) VALUES (
    NEW.time, NEW.observation_id, key, packet_store.node_key(NEW.rx_node_id),
    packet_store.node_key(NEW.src_node_id), packet_store.topic_key(NEW.topic),
    NEW.packet_type, NEW.route_type, NEW.hop_count, NEW.rssi, NEW.snr,
    NEW.advert_count, NEW.path_hash_size_bytes, NEW.frame_ciphertext_bytes, NEW.frame_payload_version,
    NEW.is_private, NEW.visibility_ok, NEW.network, NEW.topic_prefix, NEW.iata,
    packet_store.stored_hash(NEW.packet_hash,NEW.packet_uid), NEW.packet_uid, NEW.identity_version,
    NEW.identity_provenance, CASE WHEN key IS NULL THEN NEW.payload END, NEW.companion_sender,
    packet_store.pack_hex(NEW.raw_hex), NEW.path_hashes, NEW.transport_codes,
    NEW.region_scope, NEW.frame_dest_hash, NEW.frame_source_hash, NEW.frame_sender_public_key
  );
  RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION packet_store.node_key(text), packet_store.topic_key(text),
  packet_store.body_key(packet_store.read_packets), packet_store.write_packet() FROM PUBLIC;
