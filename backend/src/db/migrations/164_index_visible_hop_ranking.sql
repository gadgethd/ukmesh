-- Rank visible packet observations within each stored network label.
-- The live privacy policy and pending-rematerialization fence still run on read.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '60s';
CREATE INDEX IF NOT EXISTS packets_public_hop_rank_idx
  ON mesh.packets (network, hop_count DESC NULLS LAST, time DESC)
  WHERE hop_count IS NOT NULL AND visibility_ok IS TRUE AND is_private IS NOT TRUE;
