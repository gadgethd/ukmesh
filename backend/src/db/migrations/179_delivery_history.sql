-- Compact only finished fan-out deliveries. Live claims, attempts, event keys,
-- grant checks and retries keep their original queue row and inline payload.
-- The owner tool builds the supporting indexes before taking any batches.
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='30s';

CREATE TABLE packet_store.delivery_payloads (
  id bigserial PRIMARY KEY,
  payload jsonb NOT NULL,
  remaining integer NOT NULL CHECK (remaining >= 0)
);
ALTER TABLE core.owner_packet_share_deliveries
  ADD COLUMN payload_id bigint,
  ADD COLUMN payload_reviewed boolean NOT NULL DEFAULT false,
  ALTER COLUMN payload DROP NOT NULL,
  ADD CONSTRAINT share_delivery_payload_fk FOREIGN KEY (payload_id)
    REFERENCES packet_store.delivery_payloads(id) NOT VALID,
  ADD CONSTRAINT share_delivery_payload_check CHECK (
    (payload IS NOT NULL AND payload_id IS NULL) OR
    (payload IS NULL AND payload_id IS NOT NULL AND status IN ('succeeded','dead_lettered'))
  ) NOT VALID;

-- No runtime writer may assign a guessed payload reference. Only the owner
-- maintenance function issues references. It never shares between accounts.
CREATE FUNCTION packet_store.check_delivery_reference() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
  IF NEW.payload_id IS NOT NULL AND (TG_OP='INSERT' OR NEW.payload_id IS DISTINCT FROM OLD.payload_id)
    AND current_user::regrole <> (SELECT relowner FROM pg_class WHERE oid=TG_RELID) THEN
    RAISE EXCEPTION 'invalid delivery payload reference' USING ERRCODE='42501';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER check_delivery_reference BEFORE INSERT OR UPDATE OF payload_id
  ON core.owner_packet_share_deliveries FOR EACH ROW EXECUTE FUNCTION packet_store.check_delivery_reference();

-- Restore the complete inline payload if a terminal row ever re-enters
-- service. A newly provided payload always supersedes a historic reference.
CREATE FUNCTION packet_store.restore_delivery_payload() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
  IF NEW.payload IS NOT NULL OR NEW.status NOT IN ('succeeded','dead_lettered') THEN
    IF NEW.payload IS NULL THEN
      SELECT payload INTO STRICT NEW.payload FROM packet_store.delivery_payloads WHERE id=OLD.payload_id;
    END IF;
    NEW.payload_id:=NULL;
    NEW.payload_reviewed:=false;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER restore_delivery_payload BEFORE UPDATE ON core.owner_packet_share_deliveries
  FOR EACH ROW WHEN (OLD.payload_id IS NOT NULL) EXECUTE FUNCTION packet_store.restore_delivery_payload();

-- A counter serializes concurrent expiry and requeue of the last two copies.
-- An FK prevents removal while any delivery still references the payload.
CREATE FUNCTION packet_store.release_delivery_payload() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE refs integer;
BEGIN
  IF TG_OP='DELETE' OR OLD.payload_id IS DISTINCT FROM NEW.payload_id THEN
    UPDATE packet_store.delivery_payloads SET remaining=remaining-1
      WHERE id=OLD.payload_id RETURNING remaining INTO STRICT refs;
    IF refs=0 THEN DELETE FROM packet_store.delivery_payloads WHERE id=OLD.payload_id; END IF;
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER release_delivery_payload AFTER UPDATE OR DELETE ON core.owner_packet_share_deliveries
  FOR EACH ROW WHEN (OLD.payload_id IS NOT NULL) EXECUTE FUNCTION packet_store.release_delivery_payload();

CREATE VIEW core.owner_packet_share_delivery_history AS
SELECT d.id,d.owner_username,d.node_id,d.destination_id,d.event_key,d.packet_hash,d.source_topic,
       d.destination_topic,coalesce(d.payload,b.payload) AS payload,d.status,d.attempts,d.next_attempt_at,
       d.last_attempt_at,d.delivered_at,d.last_error,d.claim_token,d.claim_expires_at,d.created_at,d.updated_at
FROM core.owner_packet_share_deliveries d LEFT JOIN packet_store.delivery_payloads b ON b.id=d.payload_id;
GRANT SELECT ON core.owner_packet_share_delivery_history TO meshcore_api,meshcore_worker;

CREATE FUNCTION packet_store.pack_deliveries(batch_size integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE changed integer;
BEGIN
  IF batch_size IS NULL OR batch_size NOT BETWEEN 1 AND 5000 THEN
    RAISE EXCEPTION 'invalid delivery batch size';
  END IF;
  WITH candidates AS MATERIALIZED (
    SELECT id,owner_username,node_id,packet_hash,source_topic,payload
      FROM core.owner_packet_share_deliveries
      WHERE status IN ('succeeded','dead_lettered') AND NOT payload_reviewed AND payload_id IS NULL
      ORDER BY created_at,id LIMIT batch_size FOR UPDATE SKIP LOCKED
  ), duplicates AS MATERIALIZED (
    SELECT nextval('packet_store.delivery_payloads_id_seq') AS ref,
           array_agg(id) AS ids, min(payload::text COLLATE "C")::jsonb AS body
      FROM candidates
      GROUP BY owner_username COLLATE "C",node_id COLLATE "C",packet_hash COLLATE "C",
               source_topic COLLATE "C",payload::text COLLATE "C"
      HAVING count(*)>1
  ), saved AS (
    INSERT INTO packet_store.delivery_payloads(id,payload,remaining)
      SELECT ref,body,cardinality(ids) FROM duplicates RETURNING id
  ), assignments AS (
    SELECT unnest(d.ids) AS id,s.id AS ref FROM duplicates d JOIN saved s ON s.id=d.ref
  )
  UPDATE core.owner_packet_share_deliveries d SET payload_reviewed=true,payload_id=a.ref,
    payload=CASE WHEN a.ref IS NULL THEN c.payload END
    FROM candidates c LEFT JOIN assignments a ON c.id=a.id WHERE d.id=c.id;
  GET DIAGNOSTICS changed=ROW_COUNT;
  RETURN changed;
END $$;

CREATE PROCEDURE packet_store.compact_history(job_id integer, config jsonb)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET lock_timeout='2s' AS $$
BEGIN
  IF NOT pg_try_advisory_xact_lock(hashtext('ukmesh:storage-maintenance')) THEN RETURN; END IF;
  IF config->'facts'='true'::jsonb THEN PERFORM packet_store.pack_path_facts(5000); END IF;
  IF config->'deliveries'='true'::jsonb THEN PERFORM packet_store.pack_deliveries(5000); END IF;
END $$;
REVOKE ALL ON FUNCTION packet_store.check_delivery_reference(), packet_store.restore_delivery_payload(),
  packet_store.release_delivery_payload(), packet_store.pack_deliveries(integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE packet_store.compact_history(integer,jsonb) FROM PUBLIC;
