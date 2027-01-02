-- An empty store, deliberately not a backfill, mirror or change of authority.
-- The storage tool populates, checks and switches it under a maintenance lock.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE SCHEMA packet_store;
REVOKE ALL ON SCHEMA packet_store FROM PUBLIC;

-- Keys are local to this database. Preserve spelling, aliases and unknown IDs
-- independently of mutable core.nodes and the privacy/identity projections.
CREATE TABLE packet_store.nodes (
  id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  node_id text COLLATE "C" NOT NULL UNIQUE
);
CREATE TABLE packet_store.topics (
  id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  topic text COLLATE "C" NOT NULL UNIQUE
);

-- 00 means exact UTF-8 text (including mixed case, odd-length, malformed and
-- legacy values). 01/02 store a single binary copy with its original case.
CREATE FUNCTION packet_store.pack_hex(value text) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
  SELECT CASE
    WHEN length(value)%2=0 AND value !~ '[^0-9A-F]' THEN '\x01'::bytea || decode(value,'hex')
    WHEN length(value)%2=0 AND value !~ '[^0-9a-f]' THEN '\x02'::bytea || decode(value,'hex')
    ELSE '\x00'::bytea || convert_to(value,'UTF8') END
$$;
CREATE FUNCTION packet_store.unpack_hex(value bytea) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
  SELECT CASE get_byte(value,0)
    WHEN 1 THEN upper(encode(substr(value,2),'hex'))
    WHEN 2 THEN encode(substr(value,2),'hex')
    ELSE convert_from(substr(value,2),'UTF8') END
$$;

-- NULL is the compact spelling of the normal uppercase canonical UID.
-- Every other legacy hash, including a short/empty alias, round-trips.
CREATE FUNCTION packet_store.stored_hash(value text, uid bytea) RETURNS bytea
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT packet_store.pack_hex(NULLIF(value COLLATE "C",upper(encode(uid,'hex'))))
$$;
CREATE FUNCTION packet_store.public_hash(value bytea, uid bytea) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT coalesce(packet_store.unpack_hex(value),upper(encode(uid,'hex')))
$$;

-- A fingerprint is an index key, never proof of equality. The writer also
-- checks every field. Unknown versions, absent UIDs, SQL NULL and collisions
-- remain inline. A JSON null is different from a SQL NULL.
CREATE FUNCTION packet_store.fingerprint(net text, uid bytea, ver text, kind integer, body jsonb)
RETURNS bytea LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
  SELECT CASE WHEN octet_length(uid)=32 AND ver='wire-sha256-v1'
    THEN sha256(record_send(ROW(net, uid, ver, kind, body))) END
$$;

CREATE TABLE packet_store.bodies (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  fingerprint bytea NOT NULL UNIQUE,
  network text NOT NULL,
  packet_uid bytea NOT NULL,
  identity_version text NOT NULL,
  packet_type integer NOT NULL,
  payload jsonb NOT NULL,
  last_observed timestamptz NOT NULL,
  CHECK (packet_store.fingerprint(network, packet_uid, identity_version, packet_type, payload)
         IS NOT DISTINCT FROM fingerprint)
);
CREATE INDEX bodies_expiry ON packet_store.bodies(last_observed);

-- Each row is one reception. Do not coalesce by hash, UID or signal/path.
-- Keep the UID local for indexed lookups and the full frame on its reception.
CREATE TABLE packet_store.packets (
  time timestamptz NOT NULL,
  observation_id uuid,
  body_id bigint,
  rx_id integer,
  src_id integer,
  topic_id integer NOT NULL,
  packet_type integer,
  route_type integer,
  hop_count integer,
  rssi double precision,
  snr double precision,
  advert_count integer,
  path_hash_size_bytes integer,
  frame_ciphertext_bytes integer,
  frame_payload_version smallint,
  is_private boolean NOT NULL,
  visibility_ok boolean NOT NULL,
  network text NOT NULL,
  topic_prefix text NOT NULL,
  iata text,
  hash_bytes bytea,
  packet_uid bytea,
  identity_version text,
  identity_provenance text,
  inline_payload jsonb,
  companion_sender text,
  raw_frame bytea,
  path_hashes text[],
  transport_codes text,
  region_scope text,
  frame_dest_hash text,
  frame_source_hash text,
  frame_sender_public_key text,
  CHECK (hash_bytes IS NOT NULL OR packet_uid IS NOT NULL),
  CHECK (body_id IS NULL OR inline_payload IS NULL)
);
SELECT public.create_hypertable('packet_store.packets','time',
  chunk_time_interval => interval '1 day', create_default_indexes => false);
-- Also supplies ordered time scans. Avoid indexing the full topic and frame.
CREATE UNIQUE INDEX packets_time_observation_id_uidx ON packet_store.packets(time, observation_id);
CREATE INDEX packets_network_time_idx ON packet_store.packets(network, time DESC);
CREATE INDEX packets_rx_idx ON packet_store.packets(rx_id, time DESC) WHERE rx_id IS NOT NULL;
CREATE INDEX packets_src_idx ON packet_store.packets(src_id, time DESC) WHERE src_id IS NOT NULL;
CREATE INDEX packets_observer_source_time_idx ON packet_store.packets(rx_id, src_id, time DESC)
  INCLUDE (network) WHERE src_id IS NOT NULL;
CREATE INDEX packets_packet_uid_idx ON packet_store.packets(packet_uid) WHERE packet_uid IS NOT NULL;
CREATE INDEX packets_hash_idx ON packet_store.packets USING hash (packet_store.public_hash(hash_bytes, packet_uid));
CREATE INDEX idx_packets_message_time ON packet_store.packets(network, time DESC) WHERE packet_type = 5;
CREATE INDEX packets_public_hop_rank_idx ON packet_store.packets(network, hop_count DESC NULLS LAST, time DESC)
  WHERE hop_count IS NOT NULL AND visibility_ok IS TRUE AND is_private IS NOT TRUE;
CREATE INDEX packets_region_scope_time_idx ON packet_store.packets(region_scope, time DESC) WHERE region_scope IS NOT NULL;
CREATE INDEX packets_ml_time_idx ON packet_store.packets(time)
  WHERE path_hash_size_bytes > 1 AND path_hashes IS NOT NULL;
ALTER TABLE packet_store.packets SET (
  timescaledb.compress, timescaledb.compress_segmentby='network', timescaledb.compress_orderby='time DESC'
);

-- LEFT JOIN + unique lookup keys let PostgreSQL discard unnecessary joins.
-- Match the established column order, including nullable migration 171 fields.
CREATE VIEW packet_store.read_packets AS
SELECT p.time, packet_store.public_hash(p.hash_bytes, p.packet_uid) AS packet_hash,
       rx.node_id COLLATE "default" AS rx_node_id, src.node_id COLLATE "default" AS src_node_id,
       t.topic COLLATE "default" AS topic, p.topic_prefix, p.iata, p.packet_type, p.route_type, p.hop_count,
       p.rssi, p.snr, COALESCE(p.inline_payload,b.payload) AS payload,
       p.companion_sender, packet_store.unpack_hex(p.raw_frame) AS raw_hex,
       p.advert_count, p.path_hashes, p.path_hash_size_bytes, p.network, p.transport_codes, p.region_scope,
       p.is_private, p.visibility_ok, p.observation_id, p.packet_uid, p.identity_version, p.identity_provenance,
       p.frame_dest_hash, p.frame_source_hash, p.frame_sender_public_key, p.frame_payload_version, p.frame_ciphertext_bytes
FROM packet_store.packets p
LEFT JOIN packet_store.nodes rx ON rx.id=p.rx_id
LEFT JOIN packet_store.nodes src ON src.id=p.src_id
LEFT JOIN packet_store.topics t ON t.id=p.topic_id
LEFT JOIN packet_store.bodies b ON b.id=p.body_id;

-- Storage-only permissions. The existing API and companion permissions will
-- be copied onto the logical view, never onto the underlying dictionaries.
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA packet_store FROM PUBLIC;
-- These pure formatters run as the caller of a view, including downstream
-- roles without access to packet_store. They take values, never lookup IDs.
GRANT USAGE ON SCHEMA packet_store TO PUBLIC;
GRANT EXECUTE ON FUNCTION packet_store.unpack_hex(bytea), packet_store.public_hash(bytea,bytea) TO PUBLIC;

CREATE TABLE packet_store.copy_windows (
  window_start timestamptz PRIMARY KEY,
  observations bigint NOT NULL,
  verified_at timestamptz NOT NULL
);

CREATE TABLE packet_store.cutover (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  switched_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  backup_id text NOT NULL,
  verified_rows bigint NOT NULL
);
