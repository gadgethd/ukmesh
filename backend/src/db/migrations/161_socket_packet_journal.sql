-- The writer's sequence is ordered by commit. Attach live event identity to
-- that position, leaving the payload and its visibility flags on mesh.packets.
SET LOCAL lock_timeout = '5s';
ALTER TABLE mesh.ingest_observation_ledger
  ADD COLUMN socket_event_id text,
  ADD COLUMN socket_event_ms bigint;

GRANT SELECT (seq, observation_id, observed_at, socket_event_id, socket_event_ms)
  ON mesh.ingest_observation_ledger TO meshcore_api;
-- A single indexed checkpoint also fences cursors issued before the upgrade.
CREATE TABLE mesh.socket_packet_retention (
  singleton boolean PRIMARY KEY CHECK (singleton),
  floor bigint NOT NULL
);
INSERT INTO mesh.socket_packet_retention
  SELECT true, COALESCE(max(seq), 0) FROM mesh.ingest_observation_ledger;
GRANT SELECT ON mesh.socket_packet_retention TO meshcore_api;

CREATE FUNCTION mesh.advance_socket_packet_floor() RETURNS trigger
  LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
DECLARE removed bigint;
BEGIN
  SELECT max(seq) INTO removed FROM deleted_observations;
  IF removed IS NOT NULL THEN
    UPDATE mesh.socket_packet_retention SET floor = GREATEST(floor, removed);
  END IF;
  RETURN NULL;
END;
$$;
CREATE TRIGGER socket_packet_retention_on_delete AFTER DELETE ON mesh.ingest_observation_ledger
  REFERENCING OLD TABLE AS deleted_observations FOR EACH STATEMENT
  EXECUTE FUNCTION mesh.advance_socket_packet_floor();
GRANT INSERT (socket_event_id, socket_event_ms) ON mesh.ingest_observation_ledger TO meshcore_ingest;
