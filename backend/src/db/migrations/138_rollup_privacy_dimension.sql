-- 138_rollup_privacy_dimension.sql
-- Make the hourly packet rollup carry the same privacy dimension the raw read
-- path filters on, so aggregate chart reads stop over-counting private and
-- not-yet-visible traffic.
--
-- Background: mesh.packet_hourly_stats is written by the packet ingest
-- transaction with no privacy predicate, while every raw chart query filters
-- with publicPacketPrivacySql() (visibility_ok, is_private, materialisation
-- generation). On 1 December the rollup counted 180,744 packets for a 24 h
-- window where the filtered raw path counted 97,566 -- the public bars ran
-- ~85 % high while the headline summary stayed correct.
--
-- The fix is a dimension, not an arithmetic change: private and public traffic
-- for the same hour must land in different rows so the read path can apply the
-- same predicate it applies to raw. visibility_generation is payload, not key:
-- it records the ops.public_visibility_state generation that was current when
-- the row was accumulated, and the read path only trusts rows at the current
-- generation.
--
-- Idempotent: columns use IF NOT EXISTS, and the primary-key swap only runs if
-- the key does not already contain the privacy dimension.
--
-- Reversible: DROP the three columns and restore the seven-column primary key.

SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '300s';

ALTER TABLE mesh.packet_hourly_stats
  ADD COLUMN IF NOT EXISTS is_private boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS visibility_ok boolean NOT NULL DEFAULT true,
  ADD COLUMN IF NOT EXISTS visibility_generation bigint NOT NULL DEFAULT 0;

DO $$
DECLARE
  pk_privacy_columns integer;
BEGIN
  -- Count key columns (not merely existing attributes) so a re-run after a
  -- partial application still performs the swap, and a completed swap is a
  -- no-op.
  SELECT COUNT(*)::integer
    INTO pk_privacy_columns
    FROM pg_index index_state
    JOIN pg_attribute attribute
      ON attribute.attrelid = index_state.indrelid
     AND attribute.attnum = ANY (index_state.indkey)
   WHERE index_state.indrelid = 'mesh.packet_hourly_stats'::regclass
     AND index_state.indisprimary
     AND attribute.attname IN ('is_private', 'visibility_ok');

  IF pk_privacy_columns < 2 THEN
    ALTER TABLE mesh.packet_hourly_stats
      DROP CONSTRAINT IF EXISTS packet_hourly_stats_pkey;
    ALTER TABLE mesh.packet_hourly_stats
      ADD CONSTRAINT packet_hourly_stats_pkey PRIMARY KEY (
        network, hour, packet_type, hop_count, route_type,
        transport_code, region_scope, is_private, visibility_ok
      );
  END IF;
END $$;

COMMENT ON COLUMN mesh.packet_hourly_stats.is_private IS
  'Privacy state of the packets counted in this row; part of the rollup key.';
COMMENT ON COLUMN mesh.packet_hourly_stats.visibility_ok IS
  'Path/visibility state of the packets counted in this row; part of the rollup key.';
COMMENT ON COLUMN mesh.packet_hourly_stats.visibility_generation IS
  'ops.public_visibility_state generation current when this row was accumulated; readers ignore rows below the current generation.';
