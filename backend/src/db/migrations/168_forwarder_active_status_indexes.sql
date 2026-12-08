-- Forwarder pollers (5s cadence) filter the delivery queues by status; without
-- these partial indexes every pass seq-scans 300k-800k historical rows and the
-- resulting read churn saturates IO (statement timeouts across the app).
--
-- Plain (non-CONCURRENTLY) CREATE INDEX on purpose: both indexes already exist
-- in production, so this migration is a no-op there, and a blocking build only
-- ever runs on a fresh database at migration time. CONCURRENTLY would be the
-- first non-transactional migration in the band, and the runner holds the
-- session advisory lock while CIC waits for every other transaction — a second
-- runner blocked on that lock then deadlocks against it (reproduced by
-- test:ingest-integration's two-concurrent-runner fixture).
CREATE INDEX IF NOT EXISTS owner_packet_share_deliveries_active_status_idx
  ON core.owner_packet_share_deliveries (status, claim_expires_at)
  WHERE status IN ('pending','failed','delivering');

CREATE INDEX IF NOT EXISTS public_feed_deliveries_active_status_idx
  ON ops.public_feed_deliveries (status, claim_expires_at)
  WHERE status IN ('pending','failed','delivering');
