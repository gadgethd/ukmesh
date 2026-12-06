import { UKMESH_NETWORKS, UKMESH_NETWORK_SQL_LIST } from '../../networks.js';
import { regionMemberIdsSql } from '../../regions/filter.js';
import { regionNodeSourceSql } from '../../regions/nodeSource.js';
import type { NodeCandidatePlan } from '../../nodes/identitySource.js';

/** The caller-supplied network/observer scope, structurally satisfied by the
 * HTTP visibility scope without this query layer depending on HTTP types. */
export type NetworkFilterScope = { network?: string; observer?: string };

export type NetworkFilters = {
  params: unknown[];
  nodeSource?: string;
  nodeCandidates?: NodeCandidatePlan;
  packets: string;
  packetsAlias: (alias: string) => string;
  nodes: string;
  nodesAlias: (alias: string) => string;
};

/** Resolve one requested identity into its canonical id and every stored alias.
 * The subquery is uncorrelated, so PostgreSQL evaluates it once while retaining
 * an indexable `packet_node_id = ANY(...)` predicate on packet scans. */
export function nodeAliasArraySql(requestedNodeParam: string): string {
  return `ARRAY(
    WITH requested_identity AS MATERIALIZED (
      SELECT COALESCE(
        (SELECT alias.canonical_node_id
           FROM core.node_identity_aliases alias
          WHERE alias.source_node_id = UPPER(BTRIM(${requestedNodeParam}))),
        UPPER(BTRIM(${requestedNodeParam}))
      ) AS canonical_node_id
    )
    SELECT canonical_node_id FROM requested_identity
    UNION
    SELECT alias.source_node_id
      FROM core.node_identity_aliases alias
      JOIN requested_identity requested
        ON requested.canonical_node_id = alias.canonical_node_id
  )`;
}

function publicPacketFlags(alias: string): string {
  return `${alias}.visibility_ok IS TRUE AND ${alias}.is_private IS NOT TRUE`;
}

function packetVisibilityIsCurrent(): string {
  return `EXISTS (
    SELECT 1
    FROM ops.packet_visibility_materialization_state cached_visibility
    JOIN ops.public_visibility_state current_visibility
      ON current_visibility.singleton = cached_visibility.singleton
    WHERE cached_visibility.singleton = TRUE
      AND cached_visibility.visibility_generation = current_visibility.generation
  )`;
}

function unresolvedPacketRematerialization(alias: string): string {
  return `${alias}.target = 'packets' AND ${alias}.status IN ('pending', 'processing', 'failed')`;
}

export function publicPacketPrivacySql(tableAlias?: string): string {
  const alias = tableAlias || 'packets';
  const prefix = `${alias}.`;
  // Resolve the idle queue once per statement. The affected-packet checks
  // use the same database snapshot whenever any rematerialization is active.
  return `(
    ${publicPacketFlags(alias)}
    AND ${packetVisibilityIsCurrent()}
    AND CASE WHEN EXISTS (
      SELECT 1 FROM ops.privacy_rematerialization_queue queued_remat
      WHERE ${unresolvedPacketRematerialization('queued_remat')}
    ) THEN NOT EXISTS (
      SELECT 1
      FROM ops.privacy_rematerialization_queue remat
      WHERE ${unresolvedPacketRematerialization('remat')}
        AND (
          ${prefix}rx_node_id = remat.node_id
          OR ${prefix}src_node_id = remat.node_id
          OR (
            (${prefix}network = remat.network
              OR (${prefix}network IN (${UKMESH_NETWORK_SQL_LIST})
                AND remat.network IN (${UKMESH_NETWORK_SQL_LIST})))
            AND EXISTS (
              SELECT 1
              FROM unnest(COALESCE(${prefix}path_hashes, ARRAY[]::text[])) AS packet_prefix
              WHERE UPPER(packet_prefix) IN (
                UPPER(LEFT(remat.node_id, 2)),
                UPPER(LEFT(remat.node_id, 4)),
                UPPER(LEFT(remat.node_id, 6))
              )
            )
          )
        )
    ) ELSE TRUE END
  )`;
}

/** Durable packet paths outlive packet privacy bits. Derive visibility from
 * the current private-prefix tables whenever a retained path is consumed. */
export function publicPacketPathPrivacySql(alias = 'packet_paths', reader: 'default' | 'chart-worker' = 'default'): string {
  const prefix = alias ? `${alias}.` : '';
  const matchesPrivate = reader === 'chart-worker' ? 'core.chart_path_matches_private' : 'meshcore_path_matches_private';
  return `(
    meshcore_path_is_valid(${prefix}path_hashes, ${prefix}path_hash_size_bytes)
    AND NOT ${matchesPrivate}(
      ${prefix}network,
      ${prefix}rx_node_id,
      ${prefix}src_node_id,
      ${prefix}path_hashes,
      ${prefix}path_hash_size_bytes
    )
  )`;
}

function publicPacketPrivacyConditions(prefix: string): string[] {
  const alias = prefix.endsWith('.') ? prefix.slice(0, -1) : prefix;
  return [publicPacketPrivacySql(alias || undefined)];
}

function excludesLegacyTestTopic(prefix: string): string {
  return `COALESCE(NULLIF(${prefix}topic_prefix, ''), split_part(${prefix}topic, '/', 1)) <> 'meshcore-test'`;
}

function observerNodeIdsSql(observerParam: string, networkParam: string | null, networkIsMulti: boolean): string {
  const observerPacketWindow = `p.time > NOW() - INTERVAL '7 days' AND p.src_node_id IS NOT NULL
    ${networkParam ? `AND p.network ${networkIsMulti ? `= ANY(${networkParam})` : `= ${networkParam}`}` : ''}`;
  return `WITH observer_aliases AS MATERIALIZED (
    SELECT UNNEST(${nodeAliasArraySql(observerParam)}) AS node_id
  ), policy AS MATERIALIZED (
    SELECT ${packetVisibilityIsCurrent()} AS current,
           EXISTS (SELECT 1 FROM ops.privacy_rematerialization_queue remat
                   WHERE ${unresolvedPacketRematerialization('remat')}) AS rematerializing
  ), observer_sources AS MATERIALIZED (
    SELECT p.src_node_id
    FROM (SELECT node_id FROM observer_aliases
          WHERE (SELECT current AND rematerializing FROM policy)) observed
    CROSS JOIN LATERAL (
      SELECT DISTINCT p.src_node_id FROM mesh.packets p WHERE p.rx_node_id=observed.node_id
        AND ${observerPacketWindow} ORDER BY p.src_node_id OFFSET 0
    ) p
  ), public_sources AS (
    SELECT p.src_node_id
    FROM (SELECT node_id FROM observer_aliases
          WHERE (SELECT current AND NOT rematerializing FROM policy)) observed
    CROSS JOIN LATERAL (
      SELECT DISTINCT p.src_node_id FROM mesh.packets p WHERE p.rx_node_id=observed.node_id
        AND ${observerPacketWindow} AND ${publicPacketFlags('p')} ORDER BY p.src_node_id OFFSET 0
    ) p
    UNION ALL
    SELECT source.src_node_id FROM (SELECT DISTINCT src_node_id FROM observer_sources) source
    JOIN LATERAL (
      SELECT 1 FROM observer_aliases observed CROSS JOIN LATERAL (
        SELECT 1 FROM mesh.packets p WHERE p.rx_node_id=observed.node_id
          AND ${observerPacketWindow} AND p.src_node_id=source.src_node_id
          AND ${publicPacketPrivacySql('p')} LIMIT 1
      ) eligible LIMIT 1
    ) public_proof ON TRUE
  ) SELECT node_id FROM observer_aliases
    UNION SELECT COALESCE(a.canonical_node_id, UPPER(BTRIM(source.src_node_id))) AS node_id
    FROM public_sources source
    LEFT JOIN core.node_identity_aliases a ON a.source_node_id=UPPER(BTRIM(source.src_node_id))`;
}

export function networkFilters(
  network?: string,
  observer?: string,
  opts?: { includePrivacy?: boolean; region?: string },
): NetworkFilters {
  const params: unknown[] = [];
  let networkParam: string | null = null;
  let networkIsMulti = false;
  let observerParam: string | null = null;

  if (network) {
    networkParam = `$${params.length + 1}`;
    if (network === 'ukmesh') {
      params.push(UKMESH_NETWORKS);
      networkIsMulti = true;
    } else {
      params.push(network);
    }
  }

  if (observer) {
    observerParam = `$${params.length + 1}`;
    params.push(observer);
  }
  const regionParam = opts?.region ? `$${params.length + 1}` : null;
  if (regionParam) params.push(opts!.region);

  const observerIds = observerParam ? observerNodeIdsSql(observerParam, networkParam, networkIsMulti) : undefined;
  const nodeIds = regionParam
    ? `SELECT member.node_id FROM (${regionMemberIdsSql(regionParam)}) AS member(node_id)
       ${observerIds ? `WHERE member.node_id IN (${observerIds})` : ''}`
    : observerIds;

  const netEq = networkParam
    ? (networkIsMulti ? `network = ANY(${networkParam})` : `network = ${networkParam}`)
    : null;

  const packetConditions: string[] = [];
  if (netEq) {
    packetConditions.push(netEq);
    if (network !== 'test') {
      packetConditions.push(excludesLegacyTestTopic(''));
    }
  } else {
    packetConditions.push(`network IS DISTINCT FROM 'test'`);
    packetConditions.push(excludesLegacyTestTopic(''));
    packetConditions.push(`COALESCE(rx_node_id, '') NOT IN (SELECT node_id FROM core.nodes WHERE network = 'test')`);
  }
  if (observerParam) {
    packetConditions.push(
      `rx_node_id = ANY(${nodeAliasArraySql(observerParam)})`,
    );
  }
  if (opts?.includePrivacy !== false) {
    packetConditions.push(...publicPacketPrivacyConditions(''));
  }
  if (regionParam) packetConditions.push(`region_scope = '#' || ${regionParam}::text`);

  const nodeConditions = (alias?: string, candidatesApplied = false) => {
    const prefix = alias ? `${alias}.` : '';
    // The outer node_id reference inside EXISTS must be qualified: an unqualified
    // node_id there resolves to the inner table's column. Callers without an
    // alias must be querying the nodes table directly.
    const nodeRef = alias ? `${alias}.node_id` : 'nodes.node_id';
    const conditions: string[] = [];
    if (networkParam) {
      const netMatch = networkIsMulti ? `= ANY(${networkParam})` : `= ${networkParam}`;
      // nodes.network is last-writer-wins across observers, so a node heard on
      // two networks flip-flops between them and randomly drops off each map.
      // node_network_sightings records every network a node is active on, so
      // also include nodes recently sighted on the requested network(s).
      conditions.push(
        `(
          ${prefix}network ${netMatch}
          OR (
            ${prefix}network IS DISTINCT FROM 'test'
            AND EXISTS (
              SELECT 1
              FROM core.node_identity_sightings s
              WHERE s.node_id = ${nodeRef}
                AND s.network ${netMatch}
                AND s.last_seen_at > NOW() - INTERVAL '30 days'
            )
          )
        )`,
      );
    } else conditions.push(`${prefix}network IS DISTINCT FROM 'test'`);
    if (regionParam && !candidatesApplied) conditions.push(`${nodeRef} IN (${regionMemberIdsSql(regionParam)})`);
    if (observerParam && !candidatesApplied) {
      conditions.push(`${nodeRef} IN (${observerIds})`);
    }
    return conditions;
  };
  const nodeCandidates: NodeCandidatePlan | undefined = nodeIds ? {
    idsSql: nodeIds,
    rowHydration: observerParam ? 'indexed-points' : 'ordered-scan',
    afterCandidates: (alias: string) => `AND ${nodeConditions(alias, true).join(' AND ')}`,
  } : undefined;

  return {
    params,
    ...(nodeCandidates ? { nodeCandidates } : {}),
    ...(regionParam ? { nodeSource: regionNodeSourceSql(regionParam) } : {}),
    packets: packetConditions.length > 0 ? `AND ${packetConditions.join(' AND ')}` : '',
    packetsAlias: (alias: string) => {
      const prefix = `${alias}.`;
      const conditions: string[] = [];
      if (networkParam) {
        conditions.push(networkIsMulti
          ? `${prefix}network = ANY(${networkParam})`
          : `${prefix}network = ${networkParam}`);
        // `test` explicitly requests test traffic. Public scopes exclude the
        // legacy test topic marker as a defence-in-depth check for old rows.
        if (network !== 'test') {
          conditions.push(excludesLegacyTestTopic(prefix));
        }
      } else {
        conditions.push(`${prefix}network IS DISTINCT FROM 'test'`);
        conditions.push(excludesLegacyTestTopic(prefix));
        conditions.push(`COALESCE(${prefix}rx_node_id, '') NOT IN (SELECT node_id FROM core.nodes WHERE network = 'test')`);
      }
      if (observerParam) {
        conditions.push(
          `${prefix}rx_node_id = ANY(${nodeAliasArraySql(observerParam)})`,
        );
      }
      conditions.push(...publicPacketPrivacyConditions(prefix));
      if (regionParam) conditions.push(`${prefix}region_scope = '#' || ${regionParam}::text`);
      return conditions.length > 0 ? `AND ${conditions.join(' AND ')}` : '';
    },
    nodes: nodeConditions().length > 0 ? `AND ${nodeConditions().join(' AND ')}` : '',
    nodesAlias: (alias: string) => {
      const conditions = nodeConditions(alias);
      return conditions.length > 0 ? `AND ${conditions.join(' AND ')}` : '';
    },
  };
}

export function publicNetworkFilters(scope: NetworkFilterScope): NetworkFilters {
  return networkFilters(scope.network, scope.observer);
}
