-- Text rendering of the canonical UID on every historical reception can
-- dominate a hash lookup over compressed chunks. Expose one discriminator
-- to the named runtime readers. Keep their existing logical result shape.
CREATE VIEW packet_store.lookup_packets AS
SELECT p.time, packet_store.public_hash(p.hash_bytes, p.packet_uid) AS packet_hash,
       rx.node_id COLLATE "default" AS rx_node_id, src.node_id COLLATE "default" AS src_node_id,
       t.topic COLLATE "default" AS topic, p.topic_prefix, p.iata, p.packet_type, p.route_type, p.hop_count,
       p.rssi, p.snr, COALESCE(p.inline_payload,b.payload) AS payload,
       p.companion_sender, packet_store.unpack_hex(p.raw_frame) AS raw_hex,
       p.advert_count, p.path_hashes, p.path_hash_size_bytes, p.network, p.transport_codes, p.region_scope,
       p.is_private, p.visibility_ok, p.observation_id, p.packet_uid, p.identity_version, p.identity_provenance,
       p.frame_dest_hash, p.frame_source_hash, p.frame_sender_public_key, p.frame_payload_version, p.frame_ciphertext_bytes,
       p.hash_bytes IS NOT NULL AS hash_override
FROM packet_store.packets p
LEFT JOIN packet_store.nodes rx ON rx.id=p.rx_id
LEFT JOIN packet_store.nodes src ON src.id=p.src_id
LEFT JOIN packet_store.topics t ON t.id=p.topic_id
LEFT JOIN packet_store.bodies b ON b.id=p.body_id;

-- Backfill verification and the lookup must use the same projection.
CREATE OR REPLACE VIEW packet_store.read_packets AS
SELECT time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix, iata, packet_type, route_type,
       hop_count, rssi, snr, payload, companion_sender, raw_hex, advert_count, path_hashes, path_hash_size_bytes,
       network, transport_codes, region_scope, is_private, visibility_ok, observation_id, packet_uid,
       identity_version, identity_provenance, frame_dest_hash, frame_source_hash, frame_sender_public_key,
       frame_payload_version, frame_ciphertext_bytes
  FROM packet_store.lookup_packets;

-- This view never discloses a staged row. The cutover rebinds it in the
-- same transaction as mesh.packets. A constant true lets the planner keep
-- using the legacy text index until then.
CREATE VIEW mesh.packets_search AS SELECT p.*, true AS hash_override FROM mesh.packets p;
REVOKE ALL ON packet_store.lookup_packets, mesh.packets_search FROM PUBLIC;

-- Only the exact spelling reconstructed by public_hash can use a binary
-- comparison. Include even short or empty values since historical imports
-- may not have a 32 byte UID. Never uppercase a lower-case search term.
CREATE FUNCTION packet_store.lookup_uids(hashes text[]) RETURNS bytea[]
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
  SELECT ARRAY(SELECT decode(h, 'hex') FROM unnest(hashes) h
    WHERE length(h)%2=0 AND h COLLATE "C" !~ '[^0-9A-F]')
$$;

-- Invoker privileges and SQL inlining allow time, network and privacy
-- predicates to reach the underlying chunks. Use two mutually exclusive
-- branches so a noncanonical hash cannot also match by its underlying UID.
CREATE FUNCTION mesh.packets_by_hash(hashes text[]) RETURNS SETOF packet_store.read_packets
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix, iata, packet_type, route_type,
       hop_count, rssi, snr, payload, companion_sender, raw_hex, advert_count, path_hashes, path_hash_size_bytes,
       network, transport_codes, region_scope, is_private, visibility_ok, observation_id, packet_uid,
       identity_version, identity_provenance, frame_dest_hash, frame_source_hash, frame_sender_public_key,
       frame_payload_version, frame_ciphertext_bytes
    FROM mesh.packets_search
   WHERE (hash_override AND packet_hash = ANY(hashes))
      OR (NOT hash_override AND packet_uid = ANY(packet_store.lookup_uids(hashes)))
$$;
