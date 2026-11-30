-- Resolve ordinary, unaliased multibyte paths through the existing prefix indexes.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE OR REPLACE FUNCTION public.meshcore_decode_multibyte_path(input_rx_node_id text, input_hop_count integer, input_path_hash_size_bytes integer, input_path_hashes text[])
 RETURNS TABLE(fully_decoded boolean, decoded_hops smallint, decoded_path text, decoded_node_ids text[])
 LANGUAGE plpgsql
 STABLE PARALLEL SAFE
 SET search_path TO 'public'
AS $function$
DECLARE
  hops text[];
  receiver_id text;
BEGIN
  -- Ordinary radio paths consist entirely of two- or three-byte hex hashes.
  -- Keep the canonical query for unusual input, aliases and legacy spellings.
  IF input_path_hash_size_bytes IN (2, 3) THEN
    SELECT array_agg(upper(h.hash) ORDER BY h.ord) INTO hops
      FROM unnest(input_path_hashes) WITH ORDINALITY h(hash, ord)
     WHERE length(h.hash) = input_path_hash_size_bytes * 2
       AND (input_hop_count IS NULL OR h.ord <= GREATEST(input_hop_count, 0));

    IF COALESCE(cardinality(hops), 0) < 2 THEN
      RETURN QUERY SELECT false, NULL::smallint, NULL::text, NULL::text[];
      RETURN;
    END IF;
    receiver_id := upper(btrim(input_rx_node_id));
    SELECT COALESCE((SELECT a.canonical_node_id FROM core.node_identity_aliases a
                      WHERE a.source_node_id = receiver_id), receiver_id) INTO receiver_id;

    IF NOT EXISTS (SELECT 1 FROM unnest(hops) h WHERE h !~ '^[0-9A-F]+$'
                                OR length(h) <> input_path_hash_size_bytes * 2)
       AND left(receiver_id, input_path_hash_size_bytes * 2)
           IS DISTINCT FROM hops[cardinality(hops)]
       AND NOT EXISTS (
         SELECT 1 FROM core.node_identity_aliases a
          WHERE upper(left(a.source_node_id, input_path_hash_size_bytes * 2)) = ANY(hops)
             OR upper(left(a.canonical_node_id, input_path_hash_size_bytes * 2)) = ANY(hops)
       )
       AND NOT EXISTS (
         SELECT 1 FROM core.nodes n WHERE n.node_id <> upper(btrim(n.node_id))
           AND (upper(left(n.node_id, input_path_hash_size_bytes * 2)) = ANY(hops)
             OR left(upper(btrim(n.node_id)), input_path_hash_size_bytes * 2) = ANY(hops))
       ) THEN
      RETURN QUERY
        WITH matches AS (
          SELECT hop.ord, min(n.node_id) AS node_id, count(n.node_id) AS hits
            FROM unnest(hops) WITH ORDINALITY hop(hash, ord)
            LEFT JOIN core.nodes n
              ON ((input_path_hash_size_bytes = 2 AND upper(left(n.node_id, 4)) = hop.hash)
               OR (input_path_hash_size_bytes = 3 AND upper(left(n.node_id, 6)) = hop.hash))
             AND n.lat IS NOT NULL AND n.lon IS NOT NULL AND (n.role IS NULL OR n.role = 2)
           GROUP BY hop.ord
        ), result AS (
          SELECT bool_and(hits = 1) AND count(DISTINCT node_id) = cardinality(hops) AS ok,
                 array_agg(node_id ORDER BY ord) AS ids,
                 string_agg(upper(left(node_id, 6)), ' -> ' ORDER BY ord) AS path
            FROM matches
        )
        SELECT ok, CASE WHEN ok THEN cardinality(hops)::smallint END,
               CASE WHEN ok THEN path END, CASE WHEN ok THEN ids END FROM result;
      RETURN;
    END IF;
  END IF;

  RETURN QUERY
  WITH receiver AS (
    SELECT rx.role,
           COALESCE(alias.canonical_node_id, upper(btrim(input_rx_node_id))) AS node_id
      FROM (VALUES (1)) singleton(value)
      LEFT JOIN core.node_identity_aliases alias
        ON alias.source_node_id = upper(btrim(input_rx_node_id))
      LEFT JOIN LATERAL core.lookup_node_identity(
        COALESCE(alias.canonical_node_id, upper(btrim(input_rx_node_id)))) rx ON TRUE
  ), valid_hops AS (
    SELECT COALESCE(array_agg(upper(h.hash) ORDER BY h.ord), ARRAY[]::text[]) AS hashes
      FROM unnest(COALESCE(input_path_hashes, ARRAY[]::text[]))
        WITH ORDINALITY h(hash, ord)
     WHERE length(h.hash) = input_path_hash_size_bytes * 2
       AND (input_hop_count IS NULL OR h.ord <= GREATEST(input_hop_count, 0))
  ), trimmed AS (
    SELECT CASE
             WHEN receiver.role = 2
              AND cardinality(valid_hops.hashes) > 1
              AND receiver.node_id LIKE valid_hops.hashes[cardinality(valid_hops.hashes)] || '%'
               THEN valid_hops.hashes[1:cardinality(valid_hops.hashes) - 1]
             ELSE valid_hops.hashes
           END AS hashes
      FROM valid_hops
      CROSS JOIN receiver
  ), hop_matches AS (
    SELECT hop.ord,
           COUNT(node.node_id)::integer AS match_count,
           MIN(node.node_id) AS node_id
      FROM trimmed
      CROSS JOIN LATERAL unnest(trimmed.hashes) WITH ORDINALITY hop(hash, ord)
      LEFT JOIN LATERAL core.lookup_node_identity_prefix(hop.hash) node
        ON length(hop.hash) IN (4, 6)
       AND upper(left(node.node_id, length(hop.hash))) = hop.hash
       AND node.lat IS NOT NULL
       AND node.lon IS NOT NULL
       AND (node.role IS NULL OR node.role = 2)
     GROUP BY hop.ord
  ), evaluated AS (
    SELECT trimmed.hashes,
           COUNT(hop_matches.ord)::integer AS matched_hops,
           COALESCE(bool_and(hop_matches.match_count = 1), FALSE) AS every_hop_unique,
           COUNT(DISTINCT hop_matches.node_id)
             FILTER (WHERE hop_matches.match_count = 1)::integer AS distinct_nodes,
           array_agg(hop_matches.node_id ORDER BY hop_matches.ord)
             FILTER (WHERE hop_matches.match_count = 1) AS node_ids
      FROM trimmed
      LEFT JOIN hop_matches ON TRUE
     GROUP BY trimmed.hashes
  ), decoded AS (
    SELECT *,
           cardinality(hashes) >= 2
             AND matched_hops = cardinality(hashes)
             AND every_hop_unique
             AND distinct_nodes = cardinality(hashes) AS ok
      FROM evaluated
  )
  SELECT ok,
         CASE WHEN ok THEN cardinality(hashes)::smallint ELSE NULL END,
         CASE WHEN ok THEN (
           SELECT string_agg(upper(left(node_id, 6)), ' -> ' ORDER BY ord)
             FROM unnest(node_ids) WITH ORDINALITY ids(node_id, ord)
         ) ELSE NULL END,
         CASE WHEN ok THEN node_ids ELSE NULL END
    FROM decoded;
END;
$function$;
