import type pg from 'pg';
import { publicPacketPrivacySql } from '../platform/query/networkFilters.js';
import { UKMESH_NETWORK_SQL_LIST } from '../networks.js';
import type { regionRebuildSettings } from './rebuildSettings.js';

export interface ScopedPacketRow {
  packet_hash: string;
  t0: Date;
  t1: Date;
  raw: string | null;
  elems: string[] | null;
  observers: string[] | null;
}

function scopedObservations(range: string): string {
  // Transport-direct (3) carries the remaining prescribed route. Only
  // transport-flood (0) accumulates a path of relays as it travels.
  return `SELECT p.packet_hash, p.time, p.raw_hex, p.rx_node_id, p.path_hashes, p.path_hash_size_bytes
    FROM mesh.packets p
   WHERE ${range}
     AND p.network IN (${UKMESH_NETWORK_SQL_LIST})
     AND ${publicPacketPrivacySql('p')}
     AND p.route_type = 0`;
}

// Keep each packet's path union local instead of globally sorting expanded paths.
// Native array text round-trips variable lengths, dimensions, nulls and escaping.
function groupScopedObservations(observations: string): string {
  return `WITH scoped_observations AS (${observations}), packet_observation_groups AS (
  SELECT p.packet_hash,
         array_agg(p.path_hashes::text) FILTER (WHERE p.path_hash_size_bytes BETWEEN 1 AND 3
           AND cardinality(p.path_hashes) * p.path_hash_size_bytes <= 64
           AND NOT EXISTS (SELECT FROM unnest(p.path_hashes) hop
             WHERE hop IS NULL OR length(hop) <> 2 * p.path_hash_size_bytes)) AS paths,
         min(p.time) AS t0,
         max(p.time) AS t1,
         -- Packet hashes omit transport codes. Never apply one scope to
         -- paths seen with a conflicting scope for the same payload.
         CASE WHEN min(upper(substr(p.raw_hex, 3, 4))) = max(upper(substr(p.raw_hex, 3, 4)))
           THEN (array_agg(p.raw_hex ORDER BY p.time DESC, p.raw_hex COLLATE "C" DESC)
                 FILTER (WHERE p.raw_hex <> ''))[1] END AS raw,
         (array_agg(DISTINCT p.rx_node_id) FILTER (WHERE p.rx_node_id IS NOT NULL))[1:40] AS observers
    FROM scoped_observations p
   GROUP BY p.packet_hash
)
SELECT observations.packet_hash, observations.t0, observations.t1,
       observations.raw,
       -- A single observation already supplies the whole path for this packet.
       CASE WHEN cardinality(observations.paths) = 1 THEN
         (SELECT (array_agg(DISTINCT e) FILTER (WHERE e IS NOT NULL))[1:80]
            FROM unnest((observations.paths[1])::text[]) AS e)
       ELSE
         (SELECT (array_agg(DISTINCT e) FILTER (WHERE e IS NOT NULL))[1:80]
            FROM unnest(observations.paths) AS path(value)
            CROSS JOIN LATERAL unnest(path.value::text[]) AS e)
       END AS elems,
       observations.observers
  FROM packet_observation_groups observations
 ORDER BY observations.packet_hash
`;
}

const SCOPED_PACKETS_SQL = groupScopedObservations(scopedObservations(
  `p.time > transaction_timestamp() - make_interval(days => $1)
     AND p.time <= transaction_timestamp()
     AND p.packet_hash BETWEEN $2 AND $3`,
));

const PACKET_BATCH_SIZE = 2_048;
const HELD_CURSOR = 'held_region_packets';
const HELD_READ_THRESHOLD = 262_144;
const MAX_HELD_GROUPS = 4_194_304;

/**
 * Read the physical time window once and materialize its ordered packet
 * groups. COMMIT releases the source snapshot before decoding or handoff.
 */
export async function holdScopedPackets(
  client: Pick<pg.PoolClient, 'query'>,
  settings: Pick<ReturnType<typeof regionRebuildSettings>, 'windowDays' | 'maxPackets' | 'statementTimeoutMs'>,
): Promise<number | undefined> {
  const threshold = Math.min(settings.maxPackets, HELD_READ_THRESHOLD);
  const large = (await client.query<{ large: boolean }>(
    `SELECT EXISTS (
       SELECT FROM mesh.packets
       WHERE time > transaction_timestamp() - make_interval(days => $1)
         AND time <= transaction_timestamp()
       OFFSET $2 LIMIT 1
     ) AS large`, [settings.windowDays, threshold],
  )).rows[0]!.large;
  if (!large) return undefined;

  await client.query('SELECT ops.cap_region_cursor_temp()');
  await client.query('SET LOCAL enable_bitmapscan = on');
  await client.query('SET LOCAL enable_indexscan = off');
  await client.query('SET LOCAL enable_indexonlyscan = off');
  await client.query('SET LOCAL max_parallel_workers_per_gather = 0');
  await client.query("SELECT set_config('statement_timeout', $1, true)", [`${settings.statementTimeoutMs}ms`]);
  const observations = scopedObservations(`p.time > transaction_timestamp() - make_interval(days => $1)
     AND p.time <= transaction_timestamp()`);
  const statement = `DECLARE ${HELD_CURSOR} NO SCROLL CURSOR WITH HOLD FOR ${groupScopedObservations(observations)}
    LIMIT ${MAX_HELD_GROUPS + 1}`;
  await client.query(statement, [settings.windowDays]);
  return MAX_HELD_GROUPS;
}

/** Retry with a fresh consistent snapshot if the held result exceeds its cap. */
export async function prepareScopedPacketSnapshot<T>(
  client: Pick<pg.PoolClient, 'query'>,
  settings: Pick<ReturnType<typeof regionRebuildSettings>, 'windowDays' | 'maxPackets' | 'statementTimeoutMs' | 'autoPacketBitmap'>,
  readMetadata: () => Promise<T>,
): Promise<{ metadata: T; heldRows?: number; snapshotMs?: number }> {
  await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
  const metadata = await readMetadata();
  if (!settings.autoPacketBitmap) return { metadata };

  const started = performance.now();
  try {
    const heldRows = await holdScopedPackets(client, settings);
    if (heldRows === undefined) return { metadata };
    await client.query('COMMIT');
    return { metadata, heldRows, snapshotMs: performance.now() - started };
  } catch (error) {
    // PostgreSQL reports a temp_file_limit overflow as configuration_limit_exceeded.
    if (!(error instanceof Error) || !('code' in error) || error.code !== '53400') throw error;
    await client.query('ROLLBACK');
    await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    return { metadata: await readMetadata() };
  }
}

export async function readHeldScopedPackets(
  client: Pick<pg.PoolClient, 'query'>, maxRows: number,
  visit: (row: ScopedPacketRow) => void, completedUnit: (unit: number) => void | Promise<void>,
): Promise<number> {
  let count = 0, unit = 0;
  for (;;) {
    const { rows } = await client.query<ScopedPacketRow>(`FETCH FORWARD ${PACKET_BATCH_SIZE} FROM ${HELD_CURSOR}`);
    count += rows.length;
    if (count > maxRows) throw new Error('REGION_SCOPE_PACKET_CAPACITY');
    for (const row of rows) visit(row);
    if (rows.length < PACKET_BATCH_SIZE) break;
    await completedUnit(++unit);
  }
  await client.query(`CLOSE ${HELD_CURSOR}`);
  return count;
}

/** All reads use the caller's single read-only, repeatable-read snapshot. */
export async function readScopedPackets(
  client: Pick<pg.PoolClient, 'query'>,
  settings: Pick<ReturnType<typeof regionRebuildSettings>, 'windowDays' | 'maxPackets' | 'statementTimeoutMs' | 'autoPacketBitmap'>,
  visit: (row: ScopedPacketRow) => void,
  completedUnit: (unit: number) => void | Promise<void>,
): Promise<number> {
  // Choose bounds from the narrow (packet_hash, time) index. Counting raw
  // observations needs no global distinct sort and bounds distinct groups
  // even when the last hash has more observations than fit in a unit.
  const pageSize = Math.min(settings.maxPackets, 32_768);
  // The hash-only boundary benefits from index order. For the grouped range,
  // bitmap heap scans can read the same packet pages in physical order.
  const switchBitmap = settings.autoPacketBitmap &&
    (await client.query<{ enable_bitmapscan: string }>('SHOW enable_bitmapscan')).rows[0]?.enable_bitmapscan === 'off';
  let previous: string | undefined;
  let count = 0, unit = 0;
  while (true) {
    const deadline = performance.now() + settings.statementTimeoutMs;
    async function read<T extends pg.QueryResultRow>(text: string, values?: unknown[]) {
      const remaining = Math.ceil(deadline - performance.now());
      if (remaining <= 0) throw new Error('REGION_SCOPE_READ_DEADLINE');
      await client.query("SELECT set_config('statement_timeout', $1, true)", [`${remaining}ms`]);
      return (await client.query<T>({ text, values, query_timeout: remaining + 1_000 } as pg.QueryConfig)).rows;
    }
    const values: unknown[] = [settings.windowDays, pageSize];
    if (previous !== undefined) values.push(previous);
    const [bounds] = await read<{first: string | null; last: string | null; observations: number}>(`
      SELECT min(packet_hash) AS first, max(packet_hash) AS last, count(*)::int AS observations FROM (
        SELECT p.packet_hash FROM mesh.packets p
         WHERE p.time > transaction_timestamp() - make_interval(days => $1)
           AND p.time <= transaction_timestamp()
           ${previous === undefined ? '' : 'AND p.packet_hash > $3'}
         ORDER BY p.packet_hash
         LIMIT $2
      ) indexed_observations`, values);
    if (!bounds || bounds.first === null || bounds.last === null) return count;
    if (bounds.last === previous) throw new Error('REGION_SCOPE_CURSOR_STALLED');
    if (switchBitmap) await read('SET LOCAL enable_bitmapscan = on');
    await read(`DECLARE scoped_region_packets NO SCROLL CURSOR FOR ${SCOPED_PACKETS_SQL}`,
      [settings.windowDays, bounds.first, bounds.last]);
    let groups = 0;
    while (true) {
      const rows = await read<ScopedPacketRow>(`FETCH FORWARD ${PACKET_BATCH_SIZE} FROM scoped_region_packets`);
      groups += rows.length;
      if (groups > bounds.observations) throw new Error('REGION_SCOPE_PACKET_CAPACITY');
      for (const row of rows) visit(row);
      if (rows.length < PACKET_BATCH_SIZE) break;
    }
    await read('CLOSE scoped_region_packets');
    if (switchBitmap) await read('SET LOCAL enable_bitmapscan = off');
    previous = bounds.last;
    count += groups;
    await completedUnit(++unit);
    if (bounds.observations < pageSize) return count;
  }
}
