-- Directly updatable, single-relation projection for bulk privacy repair.
-- The normal packet view uses joins and has a row-at-a-time DML adapter.
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='30s';

CREATE VIEW packet_store.maintenance_packets AS
  SELECT p.time,p.network,p.packet_type,p.rx_id,p.src_id,p.path_hashes,p.path_hash_size_bytes,
         p.is_private,p.visibility_ok,
         (SELECT n.node_id FROM packet_store.nodes n WHERE n.id=p.rx_id) AS rx_node_id,
         (SELECT n.node_id FROM packet_store.nodes n WHERE n.id=p.src_id) AS src_node_id,
         coalesce(p.inline_payload,(SELECT b.payload FROM packet_store.bodies b WHERE b.id=p.body_id)) AS payload
  FROM packet_store.packets p;

CREATE FUNCTION packet_store.find_node(value text) RETURNS integer LANGUAGE sql STABLE STRICT
SECURITY DEFINER SET search_path=pg_catalog,pg_temp
BEGIN ATOMIC
  SELECT id FROM packet_store.nodes WHERE node_id=value;
END;
REVOKE ALL ON FUNCTION packet_store.find_node(text) FROM PUBLIC;
