-- 170_packet_frame_fields.sql
-- Unencrypted L1 wire metadata derived from raw_hex at ingest and backfill.
-- Additive nullable columns only; old code and the public.packets view ignore
-- them, and no existing visibility/privacy predicate changes.
--
-- Deliberately no index creation or historical backfill here: Timescale index
-- builds lock one chunk at a time and the backfill is a bounded batch job
-- (backend/backfill-frame-fields.mjs) run outside the migration runner.
ALTER TABLE mesh.packets
  ADD COLUMN IF NOT EXISTS frame_dest_hash text,
  ADD COLUMN IF NOT EXISTS frame_source_hash text,
  ADD COLUMN IF NOT EXISTS frame_sender_public_key text,
  ADD COLUMN IF NOT EXISTS frame_payload_version smallint,
  ADD COLUMN IF NOT EXISTS frame_ciphertext_bytes integer;

COMMENT ON COLUMN mesh.packets.frame_dest_hash IS
  'First L1 payload byte: destination node-hash prefix (REQ/RESPONSE/TXT_MSG/PATH/ANON_REQ).';
COMMENT ON COLUMN mesh.packets.frame_source_hash IS
  'First L1 payload byte 1: source node-hash prefix (REQ/RESPONSE/TXT_MSG/PATH); NULL when not carried.';
COMMENT ON COLUMN mesh.packets.frame_sender_public_key IS
  'Unencrypted sender Ed25519 public key (ANON_REQ field, or ADVERT identity key); NULL otherwise.';
COMMENT ON COLUMN mesh.packets.frame_payload_version IS
  'Header payload-version bits (PAYLOAD_VER_1 = 0); NULL for unparsed historical rows.';
COMMENT ON COLUMN mesh.packets.frame_ciphertext_bytes IS
  'Byte length of ciphertext after the fixed L1 header/MAC fields; NULL when unknown.';
