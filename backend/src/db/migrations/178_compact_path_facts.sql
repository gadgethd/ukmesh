-- New and legacy decoders still publish text arrays. The explicit, bounded
-- maintenance tool can convert complete one-dimensional arrays after every
-- chart reader has been upgraded. No scan or historical rewrite at startup.
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='30s';

ALTER TABLE mesh.multibyte_path_facts ADD COLUMN decoded_node_keys integer[],
  DROP CONSTRAINT multibyte_path_facts_check,
  ADD CONSTRAINT multibyte_path_facts_check CHECK (
    (fully_decoded AND decoded_hops>=2 AND decoded_path IS NOT NULL AND
      num_nonnulls(decoded_node_ids,decoded_node_keys)=1) OR
    (NOT fully_decoded AND decoded_hops IS NULL AND decoded_path IS NULL AND
      decoded_node_ids IS NULL AND decoded_node_keys IS NULL)
  ) NOT VALID;

-- An ON CONFLICT refresh from either decoder must invalidate the old keys.
CREATE FUNCTION packet_store.refresh_decoded_path() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
  IF NEW.decoded_node_ids IS NOT NULL OR NOT NEW.fully_decoded THEN
    NEW.decoded_node_keys:=NULL;
  END IF;
  RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION packet_store.refresh_decoded_path() FROM PUBLIC;
CREATE TRIGGER refresh_decoded_path BEFORE UPDATE OF fully_decoded,decoded_node_ids
  ON mesh.multibyte_path_facts FOR EACH ROW EXECUTE FUNCTION packet_store.refresh_decoded_path();

-- Resolve only the chart winners. A LEFT JOIN retains NULL elements and
-- ordinality preserves repeated hops, even through a loop.
CREATE VIEW analytics.decoded_multibyte_paths AS
SELECT f.observation_id, f.observed_at, f.packet_hash, f.decoded_hops, f.decoded_path,
       CASE WHEN f.decoded_node_keys IS NULL THEN f.decoded_node_ids ELSE ARRAY(
         SELECT n.node_id COLLATE "default"
         FROM unnest(f.decoded_node_keys) WITH ORDINALITY AS k(id,ord)
         LEFT JOIN packet_store.nodes n ON n.id=k.id ORDER BY k.ord
       ) END AS decoded_node_ids
FROM mesh.multibyte_path_facts f;
GRANT SELECT ON analytics.decoded_multibyte_paths TO meshcore_api,meshcore_worker;

CREATE FUNCTION packet_store.pack_path_facts(batch_size integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
  changed integer;
BEGIN
  IF batch_size IS NULL OR batch_size NOT BETWEEN 1 AND 5000 THEN
    RAISE EXCEPTION 'invalid path fact batch size';
  END IF;
  WITH candidates AS MATERIALIZED (
    SELECT observation_id,decoded_node_ids
    FROM mesh.multibyte_path_facts
    WHERE decoded_node_ids IS NOT NULL AND array_ndims(decoded_node_ids)=1
      AND array_lower(decoded_node_ids,1)=1
    ORDER BY observation_id LIMIT batch_size FOR UPDATE SKIP LOCKED
  )
  UPDATE mesh.multibyte_path_facts f SET decoded_node_ids=NULL,decoded_node_keys=ARRAY(
    SELECT packet_store.node_key(h.node_id) FROM unnest(c.decoded_node_ids)
      WITH ORDINALITY h(node_id,ord) ORDER BY h.ord
  ) FROM candidates c WHERE f.observation_id=c.observation_id;
  GET DIAGNOSTICS changed=ROW_COUNT;
  RETURN changed;
END $$;
REVOKE ALL ON FUNCTION packet_store.pack_path_facts(integer) FROM PUBLIC;
