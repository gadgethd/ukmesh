-- Indexed lookups expose the canonical decoder fields to chart workers.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE FUNCTION core.lookup_multibyte_decoder_nodes(lookup_key text, match_prefix boolean)
RETURNS TABLE(node_id text, role integer, positioned boolean)
LANGUAGE sql STABLE PARALLEL SAFE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
BEGIN ATOMIC
  SELECT node.node_id, node.role::integer, node.lat IS NOT NULL AND node.lon IS NOT NULL
  FROM core.lookup_node_identity(lookup_key) node
  WHERE NOT match_prefix
  UNION ALL
  SELECT node.node_id, node.role::integer, node.lat IS NOT NULL AND node.lon IS NOT NULL
  FROM core.lookup_node_identity_prefix(lookup_key) node
  WHERE match_prefix;
END;

REVOKE ALL ON FUNCTION core.lookup_multibyte_decoder_nodes(text, boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION core.lookup_multibyte_decoder_nodes(text, boolean) TO meshcore_worker;

-- Backfills apply the current private-prefix rules to durable packet paths.
CREATE FUNCTION core.chart_path_matches_private(
  network text,
  rx_node_id text,
  src_node_id text,
  path_hashes text[],
  path_hash_size_bytes integer
)
RETURNS boolean
LANGUAGE sql STABLE PARALLEL SAFE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
BEGIN ATOMIC
  SELECT public.meshcore_path_matches_private(network, rx_node_id, src_node_id, path_hashes, path_hash_size_bytes);
END;

REVOKE ALL ON FUNCTION core.chart_path_matches_private(text, text, text, text[], integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION core.chart_path_matches_private(text, text, text, text[], integer) TO meshcore_worker;
