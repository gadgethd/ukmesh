import { publicMapBasePredicate, publicMapFreshPredicate } from '../nodes/publicMap.js';
import { UKMESH_NETWORKS } from '../networks.js';
import { nodeEffectiveLastSeenSql } from '../nodes/presence.js';
import { publicIdentityNodeSourceSql } from '../nodes/identitySource.js';
import type { StatsRepositoryDeps, QueryFn } from './statsQueryBudget.js';

export function createSummaryQueries(query: QueryFn, networkFilters: StatsRepositoryDeps['networkFilters']) {
  async function fetchObserverRegionSummary(
    network: string | undefined,
    observer: string | undefined,
    queryFn: QueryFn = query,
  ) {
    const filters = networkFilters(network, observer, { includePrivacy: false });
    return queryFn(`
      WITH observations AS (
        SELECT COALESCE(NULLIF(TRIM(UPPER(p.iata)), ''), 'UNK') AS iata,
          p.packet_hash,
          COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS observer_id,
          p.time
        FROM mesh.packets p
        LEFT JOIN core.node_identity_aliases rx_alias
          ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
        WHERE p.time > NOW() - INTERVAL '7 days'
          AND p.rx_node_id IS NOT NULL
          AND p.rx_node_id <> ''
          AND p.rx_node_id ~ '^[0-9A-Fa-f]{64}$'
          ${filters.packetsAlias('p')}
      ), region_activity AS (
        SELECT iata, packet_hash, observer_id, GROUPING(packet_hash) AS observer_group, MAX(time) AS last_seen
        FROM observations
        GROUP BY GROUPING SETS ((iata, packet_hash), (iata, observer_id))
      )
      SELECT
        iata,
        COUNT(packet_hash) FILTER (WHERE observer_group = 0 AND last_seen > NOW() - INTERVAL '24 hours') AS packets_24h,
        COUNT(packet_hash) FILTER (WHERE observer_group = 0) AS packets_7d,
        COUNT(observer_id) FILTER (WHERE observer_group = 1 AND last_seen > NOW() - INTERVAL '1 minute') AS active_observers,
        COUNT(observer_id) FILTER (WHERE observer_group = 1) AS observers,
        MAX(last_seen)::text AS last_packet_at
      FROM region_activity
      GROUP BY iata
      ORDER BY packets_7d DESC, iata ASC
    `, filters.params);
  }

  async function fetchLiveObserverRegions(network: string | undefined, observer: string | undefined) {
    const filters = networkFilters(network, observer);
    return query<{ iata: string; active_observers: string; last_packet_at: string }>(`
      SELECT COALESCE(NULLIF(TRIM(UPPER(p.iata)), ''), 'UNK') AS iata,
             COUNT(DISTINCT COALESCE(a.canonical_node_id, UPPER(BTRIM(p.rx_node_id))))::text AS active_observers,
             MAX(p.time)::text AS last_packet_at
      FROM mesh.packets p
      LEFT JOIN core.node_identity_aliases a ON a.source_node_id = UPPER(BTRIM(p.rx_node_id))
      WHERE p.time > NOW() - INTERVAL '15 minutes' AND p.time <= NOW()
        AND p.rx_node_id ~ '^[0-9A-Fa-f]{64}$'
        ${filters.packetsAlias('p')}
      GROUP BY 1 ORDER BY 1`, filters.params);
  }

  async function fetchChannelTraffic(network: string | undefined, observer: string | undefined) {
    const filters = networkFilters(network, observer, { includePrivacy: false });
    return query<{ channel: string; count: string; total_count: string }>(`
      WITH group_summaries AS (
        SELECT COALESCE(p.payload->>'_summary', '') AS summary, COUNT(*) AS observations
        FROM mesh.packets p
        WHERE p.time > NOW() - INTERVAL '24 hours'
          AND p.packet_type = 5
          ${filters.packetsAlias('p')}
        GROUP BY 1
      ), decoded_group_packets AS MATERIALIZED (
        SELECT summary, observations,
          NULLIF(TRIM((regexp_match(summary, '^\\[([^\\]]+)\\]'))[1]), '') AS parsed_channel
        FROM group_summaries
      ), group_packets AS (
        SELECT
          COALESCE(
            CASE
              WHEN parsed_channel IS NOT NULL
                AND LOWER(parsed_channel) NOT IN ('encrypted', 'unknown')
                THEN parsed_channel
            END,
            CASE
              WHEN summary ILIKE '%encrypted%' THEN 'Encrypted'
              ELSE 'Unknown'
            END
          ) AS channel,
          observations
        FROM decoded_group_packets
      ),
      channel_counts AS (
        SELECT channel, SUM(observations)::bigint AS count
        FROM group_packets
        GROUP BY channel
      )
      SELECT channel, count::text, SUM(count) OVER ()::text AS total_count
      FROM channel_counts
      ORDER BY channel_counts.count DESC, channel ASC
      LIMIT 12
    `, filters.params);
  }

  async function fetchStatsSummary(network: string | undefined, observer: string | undefined) {
    const filters = networkFilters(network, observer);
    // The daily winner can be revoked after intake. Rank the currently visible
    // observations and preserve the canonical calendar window and observer window.
    const hopWindow = observer ? "NOW() - INTERVAL '30 days'" : 'CURRENT_DATE - 30';
    // Rank each historic UKMesh label with the same index as a single-network
    // lookup. Comparing those visible winners preserves the global hop/time order.
    const rankAcrossLabels = network === 'ukmesh';
    const rankedHops = `SELECT p.hop_count AS count, p.packet_hash AS hash, p.time
         FROM mesh.packets p
         WHERE p.hop_count IS NOT NULL
           AND p.time ${observer ? '>' : '>='} ${hopWindow}
           ${rankAcrossLabels ? 'AND p.network = label.network' : ''}
           ${filters.packetsAlias('p')}
         ORDER BY p.hop_count DESC NULLS LAST, p.time DESC
         LIMIT 1`;
    const longestHopResult = () => rankAcrossLabels
      ? query(`SELECT winner.count, winner.hash
               FROM unnest($${filters.params.length + 1}::text[]) AS label(network)
               CROSS JOIN LATERAL (${rankedHops}) winner
               ORDER BY winner.count DESC NULLS LAST, winner.time DESC
               LIMIT 1`, [...filters.params, UKMESH_NETWORKS])
      : query(`SELECT winner.count, winner.hash FROM (${rankedHops}) winner`, filters.params);

    const [mqttCount, packetCount, nodeSummary, longestHopCount, nodesDayCount] = await Promise.all([
      network != null
        ? query(`SELECT COUNT(DISTINCT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))) AS count
                 FROM mesh.packets p
                 LEFT JOIN core.node_identity_aliases rx_alias
                   ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
                 WHERE p.time > NOW() - INTERVAL '10 minutes'
                   AND p.rx_node_id IS NOT NULL
                   ${filters.packetsAlias('p')}`, filters.params)
        : query(`
          WITH test_active AS (
           SELECT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS rx_node_id
             FROM mesh.packets p
             LEFT JOIN core.node_identity_aliases rx_alias
               ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
            WHERE p.rx_node_id IS NOT NULL AND p.rx_node_id <> ''
              AND p.time > NOW() - INTERVAL '7 days'
            GROUP BY COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))
            HAVING MAX(p.time) = MAX(p.time) FILTER (WHERE p.network = 'test')
          )
          SELECT COUNT(DISTINCT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))) AS count
          FROM mesh.packets p
          LEFT JOIN core.node_identity_aliases rx_alias
            ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
          WHERE p.time > NOW() - INTERVAL '10 minutes'
            AND p.rx_node_id IS NOT NULL
            AND COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))
                NOT IN (SELECT rx_node_id FROM test_active)
            ${filters.packetsAlias('p')}
        `, filters.params),
      query(`SELECT COUNT(*) AS count FROM mesh.packets
             WHERE time > NOW() - INTERVAL '24 hours'
               AND rx_node_id IS NOT NULL AND rx_node_id <> ''
               ${filters.packets}`, filters.params),
      // These categories share identity/network/observer scope, but deliberately
      // retain separate map, total and international eligibility rules.
      query(`WITH scoped_nodes AS MATERIALIZED (
               SELECT name, role, lat, lon, last_seen, last_rx_at,
                      last_status_at, last_path_evidence_at, advert_count
               FROM ${publicIdentityNodeSourceSql()} nodes
               WHERE TRUE ${filters.nodes}
             ), intl AS (
               SELECT lat, lon, last_seen, advert_count
               FROM scoped_nodes nodes
               WHERE lat IS NOT NULL AND lon IS NOT NULL
                 AND lat != 0 AND lon != 0
                 AND last_seen > NOW() - INTERVAL '7 days'
                 AND (name IS NULL OR name NOT LIKE '%🚫%')
                 AND NOT (lat >= 49.8 AND lat <= 60.9 AND lon >= -8.7 AND lon <= 1.8)
                 AND (
                   (lat >= 50.75 AND lat <= 53.60 AND lon >= 3.35 AND lon <= 7.22) OR
                   (lat >= 49.50 AND lat <= 51.51 AND lon >= 2.54 AND lon <= 6.41) OR
                   (lat >= 47.27 AND lat <= 55.07 AND lon >= 5.87 AND lon <= 15.04) OR
                   (lat >= 54.56 AND lat <= 57.75 AND lon >= 8.07 AND lon <= 15.20) OR
                   (lat >= 51.44 AND lat <= 55.39 AND lon >= -10.48 AND lon <= -5.34) OR
                   (lat >= 41.33 AND lat <= 51.12 AND lon >= -5.14 AND lon <= 9.56)  OR
                   (lat >= 35.92 AND lat <= 43.79 AND lon >= -9.30 AND lon <= 4.29)  OR
                   (lat >= 36.62 AND lat <= 47.10 AND lon >= 6.61 AND lon <= 18.52)  OR
                   (lat >= 55.34 AND lat <= 69.06 AND lon >= 11.12 AND lon <= 24.17) OR
                   (lat >= 57.98 AND lat <= 71.19 AND lon >= 4.50 AND lon <= 31.10)  OR
                   (lat >= 59.81 AND lat <= 70.09 AND lon >= 19.09 AND lon <= 31.59) OR
                   (lat >= 46.37 AND lat <= 54.84 AND lon >= 14.12 AND lon <= 24.15)
                 )
             )
             SELECT
               (SELECT COUNT(*) FROM scoped_nodes nodes
                WHERE ${publicMapBasePredicate('nodes')}
                  AND ${nodeEffectiveLastSeenSql('nodes')}
                        <= NOW() - INTERVAL '14 days'
                  AND ${nodeEffectiveLastSeenSql('nodes')}
                        > NOW() - INTERVAL '28 days') AS stale_count,
               (SELECT COUNT(*) FROM scoped_nodes nodes
                WHERE ${publicMapFreshPredicate('nodes')}) AS map_node_count,
               (SELECT COUNT(*) FROM scoped_nodes nodes
                WHERE (name IS NULL OR name NOT LIKE '%🚫%')
                  AND (role IS NULL OR role != 4)) AS total_node_count,
               COUNT(*) FILTER (WHERE last_seen > NOW() - INTERVAL '1 hour') AS count_connected,
               SUM(advert_count) AS total_adverts,
               MAX(last_seen)::text AS last_seen_at,
               (SELECT lat FROM intl ORDER BY last_seen DESC LIMIT 1) AS last_lat,
               (SELECT lon FROM intl ORDER BY last_seen DESC LIMIT 1) AS last_lon
             FROM intl`, filters.params),
      longestHopResult(),
      query(`SELECT COUNT(DISTINCT COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id)))) AS count
             FROM mesh.packets p
             LEFT JOIN core.node_identity_aliases src_alias
               ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
             WHERE p.time > NOW() - INTERVAL '24 hours'
               AND p.src_node_id IS NOT NULL
               ${filters.packetsAlias('p')}`, filters.params),
    ]);

    const nodeRow = nodeSummary.rows[0];
    const countResult = (column: string) => ({ rows: nodeRow ? [{ count: nodeRow[column] }] : [] });
    const staleCount = countResult('stale_count');
    const mapNodeCount = countResult('map_node_count');
    const totalNodeCount = countResult('total_node_count');
    const internationalCount = { rows: nodeRow ? [{
      count_connected: nodeRow['count_connected'],
      total_adverts: nodeRow['total_adverts'],
      last_seen_at: nodeRow['last_seen_at'],
      last_lat: nodeRow['last_lat'],
      last_lon: nodeRow['last_lon'],
    }] : [] };

    return {
      mqttCount,
      packetCount,
      staleCount,
      mapNodeCount,
      totalNodeCount,
      longestHopCount,
      nodesDayCount,
      internationalCount,
    };
  }

  async function fetchObserverActivity(network: string | undefined) {
    const filters = networkFilters(network);
    return query<{ node_id: string; name: string | null; rx_24h: string; tx_24h: string; last_tx: string | null; last_rx: string | null }>(
      `WITH rx AS (
         SELECT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS node_id,
                COUNT(p.packet_hash)::text AS rx_24h,
                MAX(p.time)::text AS last_rx
         FROM mesh.packets p
         LEFT JOIN core.node_identity_aliases rx_alias
           ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
         WHERE p.time > NOW() - INTERVAL '24 hours'
           AND p.rx_node_id IS NOT NULL
           ${filters.packetsAlias('p')}
         GROUP BY COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))
       ),
       prefix_map AS MATERIALIZED (
         -- 3-byte path-hash prefix -> canonical node id, so relay evidence
         -- (a repeater's prefix appearing in a packet's path_hashes) can be
         -- attributed to the node that forwarded the packet.
         SELECT LEFT(node_id, 6) AS prefix, node_id AS canonical_node_id
         FROM core.node_identity_nodes
         UNION
         SELECT LEFT(source_node_id, 6) AS prefix, canonical_node_id
         FROM core.node_identity_aliases
       ),
       tx AS (
         -- tx_24h = distinct packets the node transmitted in the last 24 hours:
         --   * packets it originated (alias-resolved src rows), and
         --   * packets it relayed (its 3-byte prefix present in path_hashes).
         -- Counting originations only showed "tx 0" for repeaters that relayed
         -- hundreds of packets/day but advertise rarely (2026-09-22 fix).
         SELECT node_id,
                COUNT(DISTINCT packet_hash)::text AS tx_24h,
                MAX(time)::text AS last_tx
         FROM (
           SELECT COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id))) AS node_id,
                  p.packet_hash,
                  p.time
           FROM mesh.packets p
           LEFT JOIN core.node_identity_aliases src_alias
             ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
           WHERE p.time > NOW() - INTERVAL '24 hours'
             AND p.src_node_id IS NOT NULL
             ${filters.packetsAlias('p')}
           UNION ALL
           SELECT prefix_map.canonical_node_id AS node_id,
                  p.packet_hash,
                  p.time
           FROM mesh.packets p
           CROSS JOIN LATERAL unnest(p.path_hashes) AS path_element
           JOIN prefix_map ON prefix_map.prefix = path_element
           WHERE p.time > NOW() - INTERVAL '24 hours'
             AND p.path_hash_size_bytes >= 3
             AND p.path_hashes IS NOT NULL
             AND LENGTH(path_element) = 6
             ${filters.packetsAlias('p')}
         ) attributed
         GROUP BY node_id
       )
       SELECT
         n.node_id,
         n.name,
         rx.rx_24h,
         COALESCE(tx.tx_24h, '0') AS tx_24h,
         tx.last_tx,
         rx.last_rx
       FROM rx
       JOIN core.node_identity_nodes n ON n.node_id = rx.node_id
       LEFT JOIN tx ON tx.node_id = rx.node_id
       WHERE n.name IS NULL OR n.name NOT LIKE '%🚫%'
       ORDER BY rx.rx_24h::bigint DESC`,
      filters.params,
    );
  }

  return { fetchObserverRegionSummary, fetchLiveObserverRegions, fetchChannelTraffic, fetchStatsSummary, fetchObserverActivity };
}
