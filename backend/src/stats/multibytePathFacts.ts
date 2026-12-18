import type { QueryResultRow } from 'pg';
import { publicPacketPathPrivacySql } from '../platform/query/networkFilters.js';

type QueryFn = <T extends QueryResultRow = QueryResultRow>(
  text: string,
  params?: unknown[],
) => Promise<{ rows: T[] }>;

export type MultibyteFactBackfillResult = {
  visibilityGeneration: number;
  windowStart: Date;
  cutoff: Date;
  affectedRows: number;
};

export type MultibyteFactChunk = {
  chunkSchema: string;
  chunkName: string;
  rangeStart: Date;
  rangeEnd: Date;
  wasCompressed: boolean;
};

export type MultibyteFactWindow = {
  windowStart: Date;
  cutoff: Date;
};

export function splitMultibyteFactWindow(
  windowStart: Date,
  cutoff: Date,
  windowMinutes: number,
): MultibyteFactWindow[] {
  if (!(windowStart instanceof Date) || !Number.isFinite(windowStart.getTime())) {
    throw new Error('INVALID_MULTIBYTE_FACT_WINDOW_START');
  }
  if (!(cutoff instanceof Date) || !Number.isFinite(cutoff.getTime())) {
    throw new Error('INVALID_MULTIBYTE_FACT_CUTOFF');
  }
  if (cutoff < windowStart) throw new Error('INVALID_MULTIBYTE_FACT_WINDOW');
  if (!Number.isSafeInteger(windowMinutes) || windowMinutes < 1 || windowMinutes > 1_440) {
    throw new Error('INVALID_MULTIBYTE_FACT_WINDOW_MINUTES');
  }

  const windows: MultibyteFactWindow[] = [];
  const windowMs = windowMinutes * 60_000;
  let cursor = windowStart.getTime();
  while (cursor < cutoff.getTime()) {
    const next = Math.min(cutoff.getTime(), cursor + windowMs);
    windows.push({ windowStart: new Date(cursor), cutoff: new Date(next) });
    cursor = next;
  }
  if (windows.length === 0) windows.push({ windowStart, cutoff });
  return windows;
}

export function selectMultibyteFactChunkBatch(
  chunks: readonly MultibyteFactChunk[],
  startIndex: number,
  limit: number,
): MultibyteFactChunk[] {
  if (!Number.isSafeInteger(startIndex) || startIndex < 0) {
    throw new Error('INVALID_MULTIBYTE_FACT_CHUNK_INDEX');
  }
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 4) {
    throw new Error('INVALID_MULTIBYTE_FACT_CHUNK_LIMIT');
  }
  return chunks.slice(startIndex, startIndex + limit);
}

export async function listMultibyteFactChunks(
  query: QueryFn,
  input: { windowStart: Date; cutoff: Date },
): Promise<MultibyteFactChunk[]> {
  const result = await query<{
    chunk_schema: string;
    chunk_name: string;
    range_start: Date;
    range_end: Date;
    is_compressed: boolean;
  }>(
    `SELECT chunk_schema, chunk_name, range_start, range_end, is_compressed
       FROM timescaledb_information.chunks
      WHERE hypertable_schema = 'public'
        AND hypertable_name = 'packet_paths'
        AND range_end >= $1::timestamptz
        AND range_start <= $2::timestamptz
      ORDER BY range_start ASC`,
    [input.windowStart.toISOString(), input.cutoff.toISOString()],
  );
  return result.rows.map((row) => ({
    chunkSchema: row.chunk_schema,
    chunkName: row.chunk_name,
    rangeStart: new Date(Math.max(input.windowStart.getTime(), new Date(row.range_start).getTime())),
    rangeEnd: new Date(Math.min(input.cutoff.getTime(), new Date(row.range_end).getTime())),
    wasCompressed: row.is_compressed,
  }));
}

export async function setMultibyteFactChunkCompression(
  query: QueryFn,
  chunk: Pick<MultibyteFactChunk, 'chunkSchema' | 'chunkName'>,
  compressed: boolean,
): Promise<void> {
  if (!/^[_a-z][_a-z0-9]*$/i.test(chunk.chunkSchema)
    || !/^[_a-z][_a-z0-9]*$/i.test(chunk.chunkName)) {
    throw new Error('INVALID_MULTIBYTE_FACT_CHUNK_NAME');
  }
  const qualifiedName = `"${chunk.chunkSchema}"."${chunk.chunkName}"`;
  await query(
    `SELECT ${compressed ? 'compress_chunk' : 'decompress_chunk'}($1::regclass, TRUE)`,
    [qualifiedName],
  );
}

export function multibyteObservationIdBatchSql(): string {
  return `WITH candidates AS MATERIALIZED (
    SELECT p.tableoid AS source_tableoid, p.ctid AS source_ctid
    FROM mesh.packet_paths p
    WHERE p.time >= $1::timestamptz
      AND p.time <= $2::timestamptz
      AND p.observation_id IS NULL
      AND p.path_hash_size_bytes BETWEEN 2 AND 3
      AND COALESCE(cardinality(p.path_hashes), 0) > 0
    ORDER BY p.time ASC
    LIMIT $3::integer
  ), updated AS (
    UPDATE mesh.packet_paths p
       SET observation_id = gen_random_uuid()
      FROM candidates
     WHERE p.tableoid = candidates.source_tableoid
       AND p.ctid = candidates.source_ctid
       AND p.time >= $1::timestamptz
       AND p.time <= $2::timestamptz
    RETURNING 1
  )
  SELECT COUNT(*)::integer AS affected_rows FROM updated`;
}

export async function backfillMultibyteObservationIds(
  query: QueryFn,
  input: { windowStart: Date; cutoff: Date; batchSize: number },
): Promise<number> {
  if (!(input.windowStart instanceof Date) || !Number.isFinite(input.windowStart.getTime())) {
    throw new Error('INVALID_MULTIBYTE_FACT_WINDOW_START');
  }
  if (!(input.cutoff instanceof Date) || !Number.isFinite(input.cutoff.getTime())) {
    throw new Error('INVALID_MULTIBYTE_FACT_CUTOFF');
  }
  if (!Number.isSafeInteger(input.batchSize) || input.batchSize < 1 || input.batchSize > 10_000) {
    throw new Error('INVALID_MULTIBYTE_OBSERVATION_ID_BATCH_SIZE');
  }
  const result = await query<{ affected_rows: number }>(multibyteObservationIdBatchSql(), [
    input.windowStart.toISOString(),
    input.cutoff.toISOString(),
    input.batchSize,
  ]);
  return Number(result.rows[0]?.affected_rows ?? 0);
}

function multibyteFactInputSql(windowStart: string, cutoff: string): string {
  return `p.time >= ${windowStart}
      AND p.time <= ${cutoff}
      AND p.path_hash_size_bytes BETWEEN 2 AND 3
      AND COALESCE(cardinality(p.path_hashes), 0) > 0
      AND p.observation_id IS NOT NULL`;
}

export const MULTIBYTE_FACT_INPUT = multibyteFactInputSql('$1::timestamptz', '$2::timestamptz');

const INDEXED_LOOKUP_LIMIT_PER_PAGE = 128;
const CHART_PROJECTION_LIMIT = 64_000;

type FactRange = 'time' | 'observations' | 'next-page';

function multibyteFactSourceSql(range: FactRange | 'chart', cutoff = '$2::timestamptz'): string {
  // Fixture batches may end within a group of observations at the same time.
  const observationBounds = range === 'observations' ? `
      AND ($4::uuid IS NULL OR (p.time, p.observation_id) > ($1::timestamptz, $4::uuid))
      AND ($5::uuid IS NULL OR (p.time, p.observation_id) <= ($2::timestamptz, $5::uuid))` : '';
  const paged = range === 'next-page';
  // Carry PostgreSQL's timestamp text through the driver to preserve microseconds.
  // Select keys before decoding so a dense time interval cannot enlarge a write.
  const page = paged ? `
    AND p.time >= COALESCE($4::timestamptz, $1::timestamptz)
    AND ($4::timestamptz IS NULL OR (p.time, p.observation_id) > ($4::timestamptz, $5::uuid))
    ORDER BY p.time, p.observation_id LIMIT 16000` : '';
  const chart = range === 'chart';
  const indexed = paged || chart;
  const publicVisibility = publicPacketPathPrivacySql('p', indexed ? 'chart-worker' : 'default');
  // Keep observations streaming through the final write. Decode and classify
  // repeated paths once per complete input, including network and endpoints.
  // Arrays compare null elements as equal, preserving rows with unknown nodes.
  // Automatic rebuild pages often contain repeated paths. Resolve a small
  // working set through the canonical lookup indexes, then use a single view
  // scan for pages that would need many indexed probes.
  const indexedInputs = indexed ? `required_prefixes AS MATERIALIZED (
    SELECT DISTINCT UPPER(hop.value) AS hash
    FROM path_inputs input
    CROSS JOIN LATERAL unnest(input.path_hashes) WITH ORDINALITY hop(value, ord)
    WHERE LENGTH(hop.value) = input.path_hash_size_bytes * 2 AND hop.ord <= input.hop_limit
  ), required_receivers AS MATERIALIZED (
    SELECT DISTINCT COALESCE(alias.canonical_node_id, UPPER(BTRIM(input.endpoints[1]))) AS node_id
    FROM path_inputs input
    LEFT JOIN core.node_identity_aliases alias
      ON alias.source_node_id = UPPER(BTRIM(input.endpoints[1]))
    WHERE input.endpoints[1] IS NOT NULL
  ), use_indexed_lookups AS MATERIALIZED (
    SELECT (SELECT COUNT(*) FROM required_prefixes) <= ${INDEXED_LOOKUP_LIMIT_PER_PAGE}
      AND (SELECT COUNT(*) FROM required_receivers) <= ${INDEXED_LOOKUP_LIMIT_PER_PAGE} AS enabled
  ), ` : '';
  const input = chart ? multibyteFactInputSql(`${cutoff} - INTERVAL '168 hours'`, cutoff) : MULTIBYTE_FACT_INPUT;
  const columns = chart
    ? 'p.observation_id, p.time, p.packet_hash, p.network, p.rx_node_id, p.src_node_id, p.topic, p.topic_prefix, p.path_hashes, p.path_hash_size_bytes'
    : 'p.*';
  const sourceName = paged ? 'page' : chart ? 'chart_page' : 'observations';
  return `WITH ${sourceName} AS ${paged || chart ? '' : 'NOT '}MATERIALIZED (
    SELECT ${columns}, ARRAY[p.rx_node_id, p.src_node_id] AS endpoints,
           GREATEST(COALESCE(p.hop_count, cardinality(p.path_hashes)), 0) AS hop_limit
    FROM mesh.packet_paths p
    WHERE ${input}
      ${observationBounds}${page}${chart ? `\n      LIMIT ${CHART_PROJECTION_LIMIT + 1}` : ''}
  )${paged ? `, observations AS MATERIALIZED (
    SELECT p.* FROM page p
    WHERE NOT EXISTS (
      SELECT 1 FROM mesh.multibyte_path_facts f
      WHERE f.observation_id = p.observation_id AND f.visibility_generation = $3::bigint
    )
  )` : chart ? `, projection_budget AS MATERIALIZED (
    SELECT COUNT(*) <= ${CHART_PROJECTION_LIMIT} AS eligible FROM chart_page
  ), observations AS MATERIALIZED (
    SELECT * FROM chart_page WHERE (SELECT eligible FROM projection_budget)
  )` : ''}, path_inputs AS ${indexed ? 'MATERIALIZED ' : ''}(
    SELECT DISTINCT network, endpoints, path_hashes, path_hash_size_bytes, hop_limit
    FROM observations
  ), ${indexedInputs}identity_nodes AS MATERIALIZED (
    SELECT node_id, role, lat IS NOT NULL AND lon IS NOT NULL AS positioned
    FROM core.node_identity_nodes${indexed ? `
    WHERE NOT (SELECT enabled FROM use_indexed_lookups)
    UNION ALL
    SELECT node.node_id, node.role, node.positioned
    FROM required_receivers receiver
    CROSS JOIN LATERAL core.lookup_multibyte_decoder_nodes(receiver.node_id, FALSE) node
    WHERE (SELECT enabled FROM use_indexed_lookups)` : ''}
  ), prefix_matches AS (
    SELECT UPPER(LEFT(node.node_id, widths.width)) AS hash, node.node_id
    FROM identity_nodes node
    CROSS JOIN (VALUES (4), (6)) AS widths(width)
    WHERE ${indexed ? 'NOT (SELECT enabled FROM use_indexed_lookups) AND ' : ''}
      node.positioned AND (node.role IS NULL OR node.role = 2)
      AND LENGTH(UPPER(LEFT(node.node_id, widths.width))) = widths.width${indexed ? `
    UNION ALL
    SELECT prefix.hash, node.node_id
    FROM required_prefixes prefix
    CROSS JOIN LATERAL core.lookup_multibyte_decoder_nodes(prefix.hash, TRUE) node
    WHERE (SELECT enabled FROM use_indexed_lookups)
      AND node.positioned
      AND (node.role IS NULL OR node.role = 2)` : ''}
  ), node_prefixes AS MATERIALIZED (
    SELECT jsonb_object_agg(hash, jsonb_build_object('count', match_count, 'node_id', node_id)) AS by_hash
    FROM (
      SELECT hash, COUNT(*)::integer AS match_count, MIN(node_id) AS node_id
      FROM prefix_matches
      GROUP BY hash
    ) candidates
  ), decoded AS MATERIALIZED (
    SELECT p.network, p.endpoints, p.path_hashes, p.path_hash_size_bytes, p.hop_limit,
      ${publicVisibility} AS current_visibility_ok,
      resolution.fully_decoded,
      CASE WHEN resolution.fully_decoded THEN CARDINALITY(trimmed.hops)::smallint END AS decoded_hops,
      CASE WHEN resolution.fully_decoded THEN resolution.candidate_path END AS decoded_path,
      CASE WHEN resolution.fully_decoded THEN resolution.candidate_node_ids END AS decoded_node_ids
    FROM (
      SELECT i.*, i.endpoints[1] AS rx_node_id, i.endpoints[2] AS src_node_id FROM path_inputs i
    ) p
    LEFT JOIN core.node_identity_aliases rx_alias
      ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
    LEFT JOIN identity_nodes rx
      ON rx.node_id = COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))
    CROSS JOIN node_prefixes
    CROSS JOIN LATERAL (
      SELECT COALESCE(array_agg(UPPER(h) ORDER BY ord), ARRAY[]::text[]) AS valid_hops
      FROM unnest(p.path_hashes) WITH ORDINALITY u(h, ord)
      WHERE LENGTH(h) = p.path_hash_size_bytes * 2
        AND ord <= p.hop_limit
    ) prepared
    CROSS JOIN LATERAL (
      SELECT CASE
        WHEN rx.role = 2
          AND CARDINALITY(prepared.valid_hops) > 1
          AND UPPER(p.rx_node_id) LIKE prepared.valid_hops[CARDINALITY(prepared.valid_hops)] || '%'
        THEN prepared.valid_hops[1:CARDINALITY(prepared.valid_hops) - 1]
        ELSE prepared.valid_hops
      END AS hops
    ) trimmed
    CROSS JOIN LATERAL (
      SELECT CARDINALITY(trimmed.hops) >= 2
               AND COUNT(hop.ord) = CARDINALITY(trimmed.hops)
               AND COALESCE(BOOL_AND(matched.match_count = 1), FALSE)
               AND COUNT(DISTINCT matched.node_id) FILTER (WHERE matched.match_count = 1) = CARDINALITY(trimmed.hops)
               AS fully_decoded,
             string_agg(UPPER(LEFT(matched.node_id, 6)), ' -> ' ORDER BY hop.ord)
               FILTER (WHERE matched.match_count = 1) AS candidate_path,
             array_agg(matched.node_id ORDER BY hop.ord)
               FILTER (WHERE matched.match_count = 1) AS candidate_node_ids
      FROM unnest(trimmed.hops) WITH ORDINALITY hop(hash, ord)
      CROSS JOIN LATERAL (
        SELECT COALESCE((node_prefixes.by_hash -> hop.hash ->> 'count')::integer, 0) AS match_count,
               node_prefixes.by_hash -> hop.hash ->> 'node_id' AS node_id
      ) matched
    ) resolution
  )`;
}

function projectedFactSelect(generation: string): string {
  return `SELECT
      p.observation_id, p.time AS observed_at, p.packet_hash, network, p.rx_node_id, p.src_node_id,
      p.topic, p.topic_prefix, path_hashes, path_hash_size_bytes,
      current_visibility_ok AS visibility_ok, NOT current_visibility_ok AS is_private,
      ${generation}::bigint AS visibility_generation,
      fully_decoded, decoded_hops, decoded_path, decoded_node_ids
    FROM observations p
    LEFT JOIN decoded USING (network, endpoints, path_hashes, path_hash_size_bytes, hop_limit)`;
}

export function multibyteFactProjectionSql(scopeParameterCount: number): string {
  const cutoff = `$${scopeParameterCount + 1}::timestamptz`;
  const generation = `$${scopeParameterCount + 2}`;
  return `${multibyteFactSourceSql('chart', cutoff)}, projected AS MATERIALIZED (
    ${projectedFactSelect(generation)}
  )`;
}

export function multibyteFactBackfillSql(range: FactRange = 'time'): string {
  const paged = range === 'next-page';
  return `${multibyteFactSourceSql(range)}, written AS (
    INSERT INTO mesh.multibyte_path_facts (
      observation_id, observed_at, packet_hash, network, rx_node_id, src_node_id,
      topic, topic_prefix, path_hashes, path_hash_size_bytes,
      visibility_ok, is_private, visibility_generation,
      fully_decoded, decoded_hops, decoded_path, decoded_node_ids
    )
    ${projectedFactSelect('$3')}
    ON CONFLICT (observation_id) DO UPDATE SET
      observed_at = EXCLUDED.observed_at,
      packet_hash = EXCLUDED.packet_hash,
      network = EXCLUDED.network,
      rx_node_id = EXCLUDED.rx_node_id,
      src_node_id = EXCLUDED.src_node_id,
      topic = EXCLUDED.topic,
      topic_prefix = EXCLUDED.topic_prefix,
      path_hashes = EXCLUDED.path_hashes,
      path_hash_size_bytes = EXCLUDED.path_hash_size_bytes,
      visibility_ok = EXCLUDED.visibility_ok,
      is_private = EXCLUDED.is_private,
      visibility_generation = EXCLUDED.visibility_generation,
      fully_decoded = EXCLUDED.fully_decoded,
      decoded_hops = EXCLUDED.decoded_hops,
      decoded_path = EXCLUDED.decoded_path,
      decoded_node_ids = EXCLUDED.decoded_node_ids,
      updated_at = NOW()
    WHERE mesh.multibyte_path_facts.visibility_generation <= EXCLUDED.visibility_generation
    RETURNING 1
  )${paged ? `
  SELECT (SELECT COUNT(*)::integer FROM written) AS affected_rows,
         (SELECT COUNT(*)::integer FROM page) AS page_rows,
         last.time::text AS cursor_time, last.observation_id AS cursor_id
  FROM (SELECT time, observation_id FROM page ORDER BY time DESC, observation_id DESC LIMIT 1) last` : `, state AS (
    INSERT INTO mesh.multibyte_path_fact_state (
      singleton, visibility_generation, covered_from, covered_through, row_count, updated_at
    )
    SELECT TRUE, $3::bigint, $1::timestamptz, $2::timestamptz, COUNT(*)::bigint, NOW()
    FROM written
    ON CONFLICT (singleton) DO UPDATE SET
      visibility_generation = EXCLUDED.visibility_generation,
      covered_from = CASE
        WHEN mesh.multibyte_path_fact_state.visibility_generation = EXCLUDED.visibility_generation
          THEN LEAST(mesh.multibyte_path_fact_state.covered_from, EXCLUDED.covered_from)
        ELSE EXCLUDED.covered_from
      END,
      covered_through = CASE
        WHEN mesh.multibyte_path_fact_state.visibility_generation = EXCLUDED.visibility_generation
          THEN GREATEST(mesh.multibyte_path_fact_state.covered_through, EXCLUDED.covered_through)
        ELSE EXCLUDED.covered_through
      END,
      row_count = EXCLUDED.row_count,
      updated_at = NOW()
    WHERE mesh.multibyte_path_fact_state.visibility_generation <= EXCLUDED.visibility_generation
    RETURNING row_count
  )
  SELECT row_count::integer AS affected_rows FROM state`}`;
}

export async function backfillMultibytePathFacts(
  query: QueryFn,
  input: { windowStart: Date; cutoff: Date; visibilityGeneration: number },
): Promise<MultibyteFactBackfillResult> {
  if (!(input.windowStart instanceof Date) || !Number.isFinite(input.windowStart.getTime())) {
    throw new Error('INVALID_MULTIBYTE_FACT_WINDOW_START');
  }
  if (!(input.cutoff instanceof Date) || !Number.isFinite(input.cutoff.getTime())) {
    throw new Error('INVALID_MULTIBYTE_FACT_CUTOFF');
  }
  if (input.cutoff < input.windowStart) throw new Error('INVALID_MULTIBYTE_FACT_WINDOW');
  if (!Number.isSafeInteger(input.visibilityGeneration) || input.visibilityGeneration < 1) {
    throw new Error('INVALID_MULTIBYTE_FACT_VISIBILITY_GENERATION');
  }

  const result = await query<{ affected_rows: number }>(multibyteFactBackfillSql(), [
    input.windowStart.toISOString(),
    input.cutoff.toISOString(),
    input.visibilityGeneration,
  ]);
  return {
    ...input,
    affectedRows: Number(result.rows[0]?.affected_rows ?? 0),
  };
}

export async function multibyteFactsCoverWindow(
  query: QueryFn,
  input: { windowStart: Date; visibilityGeneration: number },
): Promise<boolean> {
  const result = await query<{ ready: boolean }>(
    `SELECT EXISTS (
       SELECT 1
       FROM mesh.multibyte_path_fact_state
       WHERE singleton = TRUE
         AND visibility_generation = $1::bigint
         AND covered_from <= $2::timestamptz
     ) AS ready`,
    [input.visibilityGeneration, input.windowStart.toISOString()],
  );
  return result.rows[0]?.ready === true;
}

export async function ensureMultibyteFactsCoverWindow(
  query: QueryFn,
  input: { windowStart: Date; cutoff: Date; visibilityGeneration: number },
): Promise<{ backfilled: boolean; affectedRows: number }> {
  if (await multibyteFactsCoverWindow(query, input)) {
    return { backfilled: false, affectedRows: 0 };
  }
  const bounds = [input.windowStart.toISOString(), input.cutoff.toISOString(), input.visibilityGeneration];
  let cursorTime: string | null = null;
  let cursorId: string | null = null;
  let affectedRows = 0;
  let coveredRows = 0;
  for (;;) {
    const page: { rows: { affected_rows: number; page_rows: number; cursor_time: string; cursor_id: string }[] } =
      await query(multibyteFactBackfillSql('next-page'), [...bounds, cursorTime, cursorId]);
    const last = page.rows[0];
    if (!last) break;
    if (!last.cursor_time || !last.cursor_id || (cursorTime === last.cursor_time && cursorId === last.cursor_id)) {
      throw new Error('INVALID_MULTIBYTE_FACT_CURSOR');
    }
    cursorTime = last.cursor_time;
    cursorId = last.cursor_id;
    affectedRows += last.affected_rows;
    coveredRows += last.page_rows;
  }

  // Only advertise the entire requested window after the last page and a fresh
  // policy check. Ingestion maintains facts for rows inserted behind the cursor.
  const published = await query(`INSERT INTO mesh.multibyte_path_fact_state
    (singleton, visibility_generation, covered_from, covered_through, row_count, updated_at)
    SELECT TRUE, $3::bigint, $1::timestamptz, $2::timestamptz, $4::bigint, NOW()
    FROM ops.public_visibility_state v JOIN ops.packet_visibility_materialization_state m USING (singleton)
    WHERE v.singleton AND v.generation = $3 AND m.visibility_generation = v.generation
      AND NOT EXISTS (SELECT 1 FROM ops.privacy_rematerialization_queue WHERE status IN ('pending','processing','failed'))
    ON CONFLICT (singleton) DO UPDATE SET
      visibility_generation = EXCLUDED.visibility_generation,
      covered_from = CASE WHEN mesh.multibyte_path_fact_state.visibility_generation = EXCLUDED.visibility_generation
        THEN LEAST(mesh.multibyte_path_fact_state.covered_from, EXCLUDED.covered_from) ELSE EXCLUDED.covered_from END,
      covered_through = CASE WHEN mesh.multibyte_path_fact_state.visibility_generation = EXCLUDED.visibility_generation
        THEN GREATEST(mesh.multibyte_path_fact_state.covered_through, EXCLUDED.covered_through) ELSE EXCLUDED.covered_through END,
      row_count = EXCLUDED.row_count, updated_at = EXCLUDED.updated_at
    WHERE mesh.multibyte_path_fact_state.visibility_generation <= EXCLUDED.visibility_generation
    RETURNING singleton`, [...bounds, coveredRows]);
  if (!published.rows.length) throw new Error('MULTIBYTE_FACT_VISIBILITY_CHANGED');
  return { backfilled: true, affectedRows };
}
