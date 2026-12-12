import { analyticsQuery, query, withTransaction } from '../db/runtime.js';
import type { DatabaseQueryFn as QueryFn } from '../db/contracts.js';
import { channelHashesForName } from '../mqtt/channelRegistry.js';
import { isPublicChannelName } from '../mqtt/channelRegistry.js';
import { sanitizePublicPacketPayload } from '../mqtt/channelRegistry.js';
import { getRamIngestMode } from '../ram/protocol.js';
import { packetDecryptionJoinSql, packetIdentityKeySql, packetIdentityReadAuthority } from '../db/packetIdentityRead.js';
import { buildScopePlaceholders } from '../db/readScope.js';
import { buildPacketScopeClause } from '../db/readScope.js';
import { buildPublicPacketPrivacyClause } from '../db/readScope.js';

/** Bound the representative page before aggregation without trimming any
 * observations belonging to the selected identities. RAM reads also admit
 * retained overlaps so their metadata can be merged without double counting.
 */
function recentPageSql(candidateCte: 'packet_candidates' | 'recent_msgs', overlapParam: string | null) {
  const limit = `$1${overlapParam ? ` + CARDINALITY(${overlapParam}::text[])` : ''}`;
  const overlapWhere = (alias: '' | 'm' = '') => {
    const hash = `${alias ? `${alias}.` : ''}packet_hash`;
    return overlapParam ? `WHERE ${hash} = ANY(${overlapParam}::text[])
        OR ${hash} IN (SELECT packet_hash FROM ${candidateCte} ORDER BY time DESC, packet_hash LIMIT $1)` : '';
  };
  return {
    selection: `SELECT * FROM ${candidateCte}
      ${overlapWhere()}
      ORDER BY time DESC, packet_hash
      LIMIT ${limit}`,
    overlapWhere,
    limit,
  };
}

/** All enrichment reads the same in-scope public observations as the counts. */
function observationMetadataSql(includeObservationIds: boolean): string {
  return `observation_stats AS (
      SELECT p.identity_key,
             ${includeObservationIds ? `ARRAY_AGG(DISTINCT p.observation_id::text)
               FILTER (WHERE p.observation_id IS NOT NULL) AS _observation_ids,` : ''}
             ARRAY_AGG(DISTINCT COALESCE(a.canonical_node_id, upper(btrim(p.rx_node_id)))
                       ORDER BY COALESCE(a.canonical_node_id, upper(btrim(p.rx_node_id))))
               FILTER (WHERE p.rx_node_id IS NOT NULL) AS observer_node_ids,
             ARRAY_AGG(DISTINCT p.iata ORDER BY p.iata)
               FILTER (WHERE NULLIF(TRIM(p.iata), '') IS NOT NULL) AS observer_iatas,
             COUNT(*) FILTER (WHERE p.direction <> 'tx')::int AS rx_count,
             COUNT(*) FILTER (WHERE p.direction = 'tx')::int AS tx_count
        FROM selected_observations p
        LEFT JOIN core.node_identity_aliases a ON a.source_node_id = upper(btrim(p.rx_node_id))
       GROUP BY p.identity_key
    ),
    observation_tags AS (
      SELECT DISTINCT ON (p.identity_key) p.identity_key, mt.tags, mt.confidence
        FROM selected_observations p
        JOIN mesh.message_tags mt ON mt.packet_hash = p.packet_hash
       WHERE mt.tags IS NOT NULL
       ORDER BY p.identity_key, mt.tagged_at DESC, mt.packet_hash
    ),
    observation_decryptions AS (
      SELECT DISTINCT ON (p.identity_key) p.identity_key, pd.summary
        FROM selected_observations p
        JOIN mesh.packet_decryptions pd ON pd.packet_hash = p.packet_hash
       ORDER BY p.identity_key, pd.created_at DESC, pd.packet_hash
    )`;
}

export async function getRecentPackets(
  limit = 200,
  network?: string,
  observer?: string,
  fields: 'full' | 'slim' = 'full',
  signal?: AbortSignal,
  readQuery: QueryFn = query,
  overlapHashes: string[] = [],
  region?: string,
) {
  const includeObservationIds = getRamIngestMode() === 'ram';
  const scope = buildScopePlaceholders(2, network, observer, region);
  const overlapParam = includeObservationIds && overlapHashes.length > 0 ? `$${2 + scope.params.length}` : null;
  const page = recentPageSql('packet_candidates', overlapParam);
  const authority = packetIdentityReadAuthority();
  const identityKey = packetIdentityKeySql('p', authority);
  const ordinarySlimFeed = network === 'ukmesh' && fields === 'slim'
    && !observer && !region && !includeObservationIds && limit <= 200;
  const useIndexedPage = ordinarySlimFeed && authority === 'uid' && Number.isSafeInteger(limit) && limit > 0;
  const visibleScope = `
        FROM mesh.packets p
       WHERE p.time > NOW() - INTERVAL '5 minutes'
         ${buildPacketScopeClause(scope, 'p', network)}
         ${buildPublicPacketPrivacyClause('p')}`;
  const observations = `
      SELECT p.time, p.packet_hash, ${identityKey} AS identity_key,
             p.observation_id, p.rx_node_id, p.src_node_id,
             p.iata, p.packet_type, p.hop_count, p.rssi, p.snr,
             p.payload->>'_summary' AS summary,
             p.payload ? 'appData' AS has_app_data,
             COALESCE(p.payload->>'direction', 'rx') AS direction,
             p.advert_count, p.path_hashes, p.path_hash_size_bytes, p.network
             ${fields === 'full' ? ', p.topic, p.topic_prefix, p.route_type, p.transport_codes, p.region_scope' : ''}
    ${visibleScope}`;
  const rankCandidates = (source: 'visible_observations' | 'indexed_observations' | 'fallback_observations') => `
      SELECT DISTINCT ON (p.identity_key) p.*
             ${includeObservationIds ? `, (CASE WHEN p.has_app_data THEN 16 ELSE 0 END
               + CASE WHEN p.src_node_id IS NOT NULL THEN 8 ELSE 0 END
               + CASE WHEN p.advert_count IS NOT NULL THEN 4 ELSE 0 END
               + CASE WHEN p.packet_type = 4 THEN 2 ELSE 0 END) AS _representative_rank,
               p.observation_id::text AS _representative_id` : ''}
        FROM ${source} p
       ORDER BY p.identity_key,
                CASE WHEN p.has_app_data THEN 1 ELSE 0 END DESC,
                CASE WHEN p.src_node_id IS NOT NULL THEN 1 ELSE 0 END DESC,
                CASE WHEN p.advert_count IS NOT NULL THEN 1 ELSE 0 END DESC,
                CASE WHEN p.packet_type = 4 THEN 1 ELSE 0 END DESC,
                p.time DESC, p.observation_id DESC NULLS LAST`;
  // An omitted identity has no visible observation newer than the seed floor.
  // A complete page strictly above that floor is therefore the exact full page.
  const observationCtes = useIndexedPage ? `
    seed AS MATERIALIZED (
      SELECT p.time, ${identityKey} AS identity_key
      ${visibleScope}
      ORDER BY p.time DESC
      LIMIT $1 * 5
    ), seed_keys AS MATERIALIZED (
      SELECT DISTINCT identity_key FROM seed
    ), seed_ready AS MATERIALIZED (
      SELECT COUNT(*) >= $1 AS enough FROM seed_keys
    ), indexed_observations AS MATERIALIZED (
      ${observations}
      AND (SELECT enough FROM seed_ready)
      AND p.packet_uid IS NOT NULL
      AND p.packet_uid = ANY(ARRAY(
        SELECT decode(identity_key, 'hex') FROM seed_keys
        WHERE identity_key !~ '[^0123456789ABCDEF]' AND LENGTH(identity_key) % 2 = 0
      ))
      UNION ALL
      ${observations}
      AND (SELECT enough FROM seed_ready)
      AND p.packet_uid IS NULL
      AND UPPER(p.packet_hash) IN (SELECT identity_key FROM seed_keys)
    ), indexed_candidates AS (
      ${rankCandidates('indexed_observations')}
    ), indexed_page AS MATERIALIZED (
      SELECT * FROM indexed_candidates ORDER BY time DESC, packet_hash LIMIT $1
    ), page_coverage AS MATERIALIZED (
      SELECT COUNT(*) = $1 AND COALESCE(MIN(time) > (SELECT MIN(time) FROM seed), FALSE) AS covered
      FROM indexed_page
    ), fallback_observations AS MATERIALIZED (
      ${observations}
      AND NOT (SELECT covered FROM page_coverage)
    ), fallback_candidates AS (
      ${rankCandidates('fallback_observations')}
    ), recent_packets AS MATERIALIZED (
      SELECT * FROM indexed_page WHERE (SELECT covered FROM page_coverage)
      UNION ALL
      (SELECT * FROM fallback_candidates ORDER BY time DESC, packet_hash LIMIT $1)
    ), visible_observations AS MATERIALIZED (
      SELECT * FROM indexed_observations WHERE (SELECT covered FROM page_coverage)
      UNION ALL
      SELECT * FROM fallback_observations
    )` : `
    visible_observations AS MATERIALIZED (
      ${observations}
    ), packet_candidates AS (
      ${rankCandidates('visible_observations')}
    ), recent_packets AS MATERIALIZED (
      ${page.selection}
    )`;
  const statement = `/* ukmesh:packets-recent */ WITH ${observationCtes},
    selected_observations AS MATERIALIZED (
      SELECT p.identity_key, p.packet_hash, p.observation_id, p.rx_node_id, p.iata, p.direction
        FROM visible_observations p
       WHERE p.identity_key IN (SELECT identity_key FROM recent_packets)
    ),
    ${observationMetadataSql(includeObservationIds)}
    SELECT
      rp.time, rp.packet_hash,
      COALESCE(pa_rx.canonical_node_id, upper(btrim(rp.rx_node_id))) AS rx_node_id,
      COALESCE(pa_src.canonical_node_id, upper(btrim(rp.src_node_id))) AS src_node_id,
      rp.packet_type, rp.hop_count, rp.rssi, rp.snr,
      COALESCE(rp.summary, ids.summary) AS summary, rp.advert_count, rp.path_hashes, rp.path_hash_size_bytes,
      ${fields === 'full'
        ? 'rp.topic, rp.topic_prefix, rp.iata, rp.route_type, rp.network, rp.transport_codes, rp.region_scope,'
        : ''}
      ${includeObservationIds ? `ps._observation_ids, rp.network AS _policy_network,
        (SELECT generation::text FROM ops.public_visibility_state WHERE singleton) AS _policy_generation,
        rp._representative_rank, rp._representative_id,` : ''}
      ps.observer_node_ids, ps.observer_iatas, ps.rx_count, ps.tx_count,
      mt.tags, mt.confidence AS tag_confidence
    FROM recent_packets rp
    LEFT JOIN core.node_identity_aliases pa_rx ON pa_rx.source_node_id = upper(btrim(rp.rx_node_id))
    LEFT JOIN core.node_identity_aliases pa_src ON pa_src.source_node_id = upper(btrim(rp.src_node_id))
    LEFT JOIN observation_stats ps ON ps.identity_key = rp.identity_key
    LEFT JOIN observation_tags mt ON mt.identity_key = rp.identity_key
    LEFT JOIN observation_decryptions ids ON ids.identity_key = rp.identity_key
    ORDER BY rp.time DESC, rp.packet_hash
    LIMIT ${page.limit}`;
  const parameters = [limit, ...scope.params, ...(overlapParam ? [overlapHashes] : [])];
  if (readQuery !== query || !ordinarySlimFeed) return (await readQuery(statement, parameters, signal)).rows;

  // Keep enough sort memory for the full-window fallback at the measured 10×
  // rate. Release the setting at the transaction boundary on the OLTP pool.
  return withTransaction(async transactionQuery => {
    await transactionQuery(`/* ukmesh:transaction */ SELECT set_config('work_mem',
      GREATEST(pg_size_bytes(current_setting('work_mem')) / 1024, 6144)::text || 'kB', true)`);
    return (await transactionQuery(statement, parameters, signal)).rows;
  }, signal);
}

/**
 * Fetch the last N GroupText (type=5) messages from the last 24 hours.
 * Used to pre-populate the channel feed on page load so it isn't blank.
 * Returns rows with the same shape as getRecentPackets.
 */
export async function getRecentMessages(
  limit = 50,
  network?: string,
  observer?: string,
  signal?: AbortSignal,
  readQuery: QueryFn = query,
  overlapHashes: string[] = [],
  region?: string,
) {
  const includeObservationIds = getRamIngestMode() === 'ram';
  const scope = buildScopePlaceholders(2, network, observer, region);
  const overlapParam = includeObservationIds && overlapHashes.length > 0 ? `$${2 + scope.params.length}` : null;
  const page = recentPageSql('recent_msgs', overlapParam);
  const res = await readQuery(
    `WITH recent_msgs AS (
      SELECT DISTINCT ON (${packetIdentityKeySql('p')})
             ${includeObservationIds ? 'CASE WHEN p.src_node_id IS NOT NULL THEN 1 ELSE 0 END AS _representative_rank,' : ''}
             ${includeObservationIds ? 'p.observation_id::text AS _representative_id,' : ''}
             p.time, p.packet_hash, p.packet_uid,
             ${packetIdentityKeySql('p')} AS identity_key,
             COALESCE(pa_rx.canonical_node_id, upper(btrim(p.rx_node_id))) AS rx_node_id,
             COALESCE(pa_src.canonical_node_id, upper(btrim(p.src_node_id))) AS src_node_id, p.topic,
             p.iata,
             p.packet_type, p.hop_count, p.rssi, p.snr, p.payload,
             p.payload->>'_summary' AS summary,
             p.advert_count, p.path_hashes, p.path_hash_size_bytes,
             p.network
      FROM mesh.packets p
      LEFT JOIN core.node_identity_aliases pa_rx ON pa_rx.source_node_id = upper(btrim(p.rx_node_id))
      LEFT JOIN core.node_identity_aliases pa_src ON pa_src.source_node_id = upper(btrim(p.src_node_id))
      WHERE p.packet_type = 5
        AND p.time > NOW() - INTERVAL '24 hours'
        ${buildPacketScopeClause(scope, 'p', network)}
        ${buildPublicPacketPrivacyClause('p')}
      ORDER BY ${packetIdentityKeySql('p')},
               CASE WHEN p.src_node_id IS NOT NULL THEN 1 ELSE 0 END DESC,
               p.time DESC, p.observation_id DESC NULLS LAST
    ),
    selected_msgs AS MATERIALIZED (
      ${page.selection}
    ),
    selected_observations AS MATERIALIZED (
      SELECT ${packetIdentityKeySql('p')} AS identity_key, p.packet_hash, p.observation_id,
             p.rx_node_id, p.iata, COALESCE(p.payload->>'direction', 'rx') AS direction
        FROM mesh.packets p
       WHERE p.time > NOW() - INTERVAL '24 hours'
         AND ${packetIdentityKeySql('p')} IN (SELECT identity_key FROM selected_msgs)
         ${buildPacketScopeClause(scope, 'p', network)}
         ${buildPublicPacketPrivacyClause('p')}
    ),
    ${observationMetadataSql(includeObservationIds)}
    SELECT
      m.time, m.packet_hash, m.rx_node_id, m.src_node_id, m.topic, m.iata,
      m.packet_type, m.hop_count, m.rssi, m.snr, m.payload,
      COALESCE(m.summary, md.summary) AS summary, m.advert_count, m.path_hashes, m.path_hash_size_bytes,
      ${includeObservationIds ? `ms._observation_ids, m.network AS _policy_network,
        (SELECT generation::text FROM ops.public_visibility_state WHERE singleton) AS _policy_generation,
        m._representative_rank, m._representative_id,` : ''}
      ms.observer_node_ids, ms.observer_iatas, ms.rx_count, ms.tx_count,
      mt.tags, mt.confidence AS tag_confidence
    FROM selected_msgs m
    LEFT JOIN observation_stats ms ON ms.identity_key = m.identity_key
    LEFT JOIN observation_tags mt ON mt.identity_key = m.identity_key
    LEFT JOIN observation_decryptions md ON md.identity_key = m.identity_key
    ${page.overlapWhere('m')}
    ORDER BY m.time DESC, m.packet_hash
    LIMIT ${page.limit}`,
    [limit, ...scope.params, ...(overlapParam ? [overlapHashes] : [])],
    signal,
  );
  return res.rows;
}

/**
 * Recent message tags for live feed enrichment. Tags are produced by the
 * tagger-worker a few seconds after a packet arrives, so the live WS feed can
 * never carry them inline; the frontend polls this and patches rows by hash.
 * Only tags whose packet is publicly visible and in scope are returned.
 */
export async function getRecentMessageTags(limit = 200, network?: string) {
  const scope = buildScopePlaceholders(2, network);
  const res = await query(
    `SELECT mt.packet_hash, mt.tags, mt.confidence, mt.tagged_at
       FROM mesh.message_tags mt
      WHERE mt.tagged_at > NOW() - INTERVAL '24 hours'
        AND EXISTS (
          SELECT 1 FROM mesh.packets p
           WHERE p.packet_hash = mt.packet_hash
             AND p.time > NOW() - INTERVAL '24 hours'
             ${buildPacketScopeClause(scope, 'p', network)}
             ${buildPublicPacketPrivacyClause('p')}
        )
      ORDER BY mt.tagged_at DESC
      LIMIT $1`,
    [limit, ...scope.params],
  );
  return res.rows;
}

/**
 * Fetch one channel's decrypted GroupText history. The WebSocket snapshot stays
 * intentionally recent and bounded; this demand-driven read reaches back 90
 * days so quiet channels can still fill the feed's 50-row view.
 */
export async function getChannelMessageHistory(
  channel: string,
  limit = 50,
  network?: string,
  observer?: string,
  readQuery: QueryFn = analyticsQuery,
) {
  const normalizedChannel = channel.trim().toLowerCase();
  if (!isPublicChannelName(normalizedChannel)) return [];
  const channelHashes = channelHashesForName(normalizedChannel);
  const scope = buildScopePlaceholders(6, network, observer);
  const historyWindow = `NOW() - INTERVAL '90 days'`;
  const channelDecryption = (placeholders: typeof scope) => {
    const decryption = packetDecryptionJoinSql('p.packet_uid', `AND sib.time > ${historyWindow}
      ${buildPacketScopeClause(placeholders, 'sib', network)}
      ${buildPublicPacketPrivacyClause('sib')}`);
    // The durable decryption can live on an older observation while the
    // selected packet still carries the generic ingest-time encrypted marker.
    return {
      ...decryption,
      summary: `COALESCE(NULLIF(BTRIM(${decryption.summary}), ''), NULLIF(BTRIM(p.payload->>'_summary'), ''))`,
    };
  };
  const selection = channelDecryption(scope);
  const historyBatchLimit = 100;
  const selectionLimit = Math.min(100, Math.max(limit, Math.ceil(limit * 1.5)));
  const selected = new Set<string>();
  let cursorTime = new Date();
  let cursorHash = '\uffff';

  while (selected.size < selectionLimit) {
    const batch = await readQuery<{ packet_hash: string; time: Date }>(
      `SELECT p.time, p.packet_hash
       FROM mesh.packets p
       ${selection.joins}
       WHERE p.packet_type = 5
         AND p.time > ${historyWindow}
         AND (
           p.time < $2::timestamptz
           OR (p.time = $2::timestamptz AND p.packet_hash < $3)
         )
         ${buildPacketScopeClause(scope, 'p', network)}
         -- Apply the complete privacy predicate after this bounded candidate
         -- page is selected. The path/private-prefix checks are intentionally
         -- not evaluated for every historical packet observation.
         AND p.visibility_ok IS TRUE
         AND p.is_private IS NOT TRUE
         AND (
           LOWER(${selection.summary}) LIKE ('[' || $4 || ']%')
           OR LOWER(COALESCE(
             p.payload->>'channelHash',
             p.payload->'decrypted'->>'channelHash',
             (${selection.decrypted})->>'channelHash',
             ''
           )) = ANY($5::text[])
         )
       ORDER BY p.time DESC, p.packet_hash DESC
       LIMIT $1`,
      [historyBatchLimit, cursorTime, cursorHash, normalizedChannel, channelHashes, ...scope.params],
    );
    if (batch.rows.length === 0) break;

    for (const row of batch.rows) {
      if (typeof row.packet_hash !== 'string' || selected.has(row.packet_hash)) continue;
      selected.add(row.packet_hash);
      if (selected.size >= selectionLimit) break;
    }

    const last = batch.rows.at(-1);
    if (!last || batch.rows.length < historyBatchLimit) break;
    cursorTime = last.time;
    cursorHash = last.packet_hash;
  }

  const selectedHashes = Array.from(selected.keys());
  if (selectedHashes.length === 0) return [];

  const detailScope = buildScopePlaceholders(2, network, observer);
  const detail = channelDecryption(detailScope);
  const res = await readQuery(
    `WITH channel_candidates AS MATERIALIZED (
      SELECT DISTINCT ON (p.packet_hash)
             p.time, p.packet_hash,
             COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS rx_node_id,
             COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id))) AS src_node_id, p.topic,
             p.iata,
             p.packet_type, p.hop_count, p.rssi, p.snr, p.payload,
             ${detail.summary} AS summary,
             p.advert_count, p.path_hashes, p.path_hash_size_bytes,
             p.network, p.visibility_ok, p.is_private
      FROM mesh.packets p
      ${detail.joins}
      LEFT JOIN core.node_identity_aliases rx_alias
        ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
      LEFT JOIN core.node_identity_aliases src_alias
        ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
      WHERE p.packet_hash = ANY($1::text[])
        AND p.packet_type = 5
        AND p.time > ${historyWindow}
        ${buildPacketScopeClause(detailScope, 'p', network)}
        AND p.visibility_ok IS TRUE
        AND p.is_private IS NOT TRUE
      ORDER BY p.packet_hash,
               CASE WHEN ${detail.summary} IS NOT NULL THEN 1 ELSE 0 END DESC,
               CASE WHEN p.payload ? 'decrypted' THEN 1 ELSE 0 END DESC,
               CASE WHEN p.src_node_id IS NOT NULL THEN 1 ELSE 0 END DESC,
               p.time DESC
    )
    SELECT
      m.time, m.packet_hash, m.rx_node_id, m.src_node_id, m.topic, m.iata,
      m.packet_type, m.hop_count, m.rssi, m.snr, m.payload,
      m.summary, m.advert_count, m.path_hashes, m.path_hash_size_bytes,
      CASE WHEN m.rx_node_id IS NOT NULL THEN ARRAY[m.rx_node_id]::text[] ELSE ARRAY[]::text[] END AS observer_node_ids,
      CASE WHEN NULLIF(TRIM(m.iata), '') IS NOT NULL THEN ARRAY[m.iata]::text[] ELSE ARRAY[]::text[] END AS observer_iatas,
      CASE WHEN COALESCE(m.payload->>'direction', 'rx') <> 'tx' THEN 1 ELSE 0 END::int AS rx_count,
      CASE WHEN COALESCE(m.payload->>'direction', 'rx') = 'tx' THEN 1 ELSE 0 END::int AS tx_count,
      mt.tags, mt.confidence AS tag_confidence
    FROM channel_candidates m
    LEFT JOIN mesh.message_tags mt ON mt.packet_hash = m.packet_hash
    WHERE 1 = 1
      ${buildPublicPacketPrivacyClause('m')}
    ORDER BY m.time DESC`,
    [selectedHashes, ...detailScope.params],
  );
  const channelPrefix = `[${normalizedChannel}]`;
  return res.rows.slice(0, limit).map((row) => {
    const summary = typeof row.summary === 'string' ? row.summary.trim() : '';
    if (summary.toLowerCase().startsWith(channelPrefix)) return row;
    // A channel-hash match can carry the generic live "[encrypted]" marker;
    // normalize it to the selected channel so the existing feed scope matcher
    // includes the row without changing the live packet path.
    return { ...row, summary: `${channelPrefix}${summary ? ` ${summary}` : ''}` };
  });
}

export async function getRecentPacketEvents(limit = 200, network?: string, observer?: string, region?: string) {
  const scope = buildScopePlaceholders(2, network, observer, region);
  const params: unknown[] = [limit, ...scope.params];
  const res = await query(
    `SELECT
        p.time, p.packet_hash,
        COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS rx_node_id,
        COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id))) AS src_node_id,
        p.topic, p.iata,
        p.packet_type, p.hop_count, p.rssi, p.snr, p.payload,
        p.payload->>'_summary' AS summary,
        p.advert_count, p.path_hashes, p.path_hash_size_bytes,
        p.region_scope
     FROM mesh.packets p
     LEFT JOIN core.node_identity_aliases rx_alias
       ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
     LEFT JOIN core.node_identity_aliases src_alias
       ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
     WHERE p.time > NOW() - INTERVAL '24 hours'
         ${buildPacketScopeClause(scope, 'p', network)}
         ${buildPublicPacketPrivacyClause('p')}
     ORDER BY p.time DESC
     LIMIT $1`,
    params,
  );
  return res.rows;
}

export async function getPacketDetail(hash: string, network = 'ukmesh') {
  const scope = buildScopePlaceholders(2, network);
  const result = await query(
    `/* ukmesh:packet-detail */ WITH visible AS MATERIALIZED (
       SELECT p.time, p.packet_hash, p.rx_node_id, p.src_node_id, p.topic, p.iata,
              p.packet_type, p.route_type, p.hop_count, p.rssi, p.snr,
              p.payload, p.path_hashes, p.path_hash_size_bytes, p.raw_hex
       FROM mesh.packets p
       WHERE p.packet_hash = $1
         ${buildPacketScopeClause(scope, 'p', network)}
         ${buildPublicPacketPrivacyClause('p')}
     ), primary_packet AS (
       SELECT * FROM visible
       ORDER BY (src_node_id IS NOT NULL) DESC, (raw_hex IS NOT NULL) DESC, time DESC
       LIMIT 1
     )
     SELECT primary_packet.*, mt.tags, mt.confidence AS tag_confidence,
       (SELECT json_agg(json_build_object(
          'rxNodeId', COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(v.rx_node_id))),
          'iata', v.iata, 'time', v.time, 'rssi', v.rssi, 'snr', v.snr, 'hopCount', v.hop_count
        ) ORDER BY v.time)
        FROM visible v
        LEFT JOIN core.node_identity_aliases rx_alias ON rx_alias.source_node_id = UPPER(BTRIM(v.rx_node_id))
       ) AS observations
     FROM primary_packet
     LEFT JOIN mesh.message_tags mt ON mt.packet_hash = primary_packet.packet_hash`,
    [hash, ...scope.params],
  );
  const row = result.rows[0];
  if (!row) return null;
  return {
    time: row.time as Date,
    packetHash: row.packet_hash as string,
    rxNodeId: row.rx_node_id as string | null,
    srcNodeId: row.src_node_id as string | null,
    topic: row.topic as string,
    iata: row.iata as string | null,
    packetType: row.packet_type as number | null,
    routeType: row.route_type as number | null,
    hopCount: row.hop_count as number | null,
    rssi: row.rssi as number | null,
    snr: row.snr as number | null,
    payload: sanitizePublicPacketPayload(row.payload as Record<string, unknown> | null),
    pathHashes: row.path_hashes as string[] | null,
    pathHashSizeBytes: row.path_hash_size_bytes as number | null,
    rawHex: row.raw_hex as string | null,
    tags: (row.tags as Record<string, unknown> | null) ?? null,
    tagConfidence: (row.tag_confidence as Record<string, unknown> | null) ?? null,
    observations: (row.observations as Array<{
      rxNodeId: string | null; iata: string | null; time: string;
      rssi: number | null; snr: number | null; hopCount: number | null;
    }>).map((observation) => ({ ...observation, time: new Date(observation.time) })),
  };
}
