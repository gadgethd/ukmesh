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
  return `SELECT p.packet_hash, p.time, p.raw_hex, p.rx_node_id, p.path_hashes, p.route_type
    FROM mesh.packets p
   WHERE ${range}
     AND p.network IN (${UKMESH_NETWORK_SQL_LIST})
     AND ${publicPacketPrivacySql('p')}
     AND p.route_type IN (0, 3)`;
}

// Keep each packet's path union local instead of globally sorting expanded paths.
// Native array text round-trips variable lengths, dimensions, nulls and escaping.
function groupScopedObservations(observations: string): string {
  return `WITH scoped_observations AS (${observations}), packet_observation_groups AS (
  SELECT p.packet_hash,
         array_agg(p.path_hashes::text) AS paths,
         min(p.time) AS t0,
         max(p.time) AS t1,
         (array_agg(p.raw_hex ORDER BY p.time DESC, p.raw_hex COLLATE "C" DESC)
                 FILTER (WHERE p.route_type IN (0, 3) AND p.raw_hex <> ''))[1] AS raw,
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
const MAX_TIME_RUNS = 16;
const OBSERVATIONS_PER_RUN = 262_144;

interface PlanNode {
  'Node Type': string;
  'Parent Relationship'?: string;
  Plans?: PlanNode[];
}

function hasBoundedMerge(plan: PlanNode): boolean {
  if (plan['Node Type'] === 'Sort' || plan['Node Type'] === 'Append' || plan['Node Type'] === 'Gather') return false;
  if (plan['Node Type'] === 'Merge Append') return true;
  return plan.Plans?.some(child => child['Parent Relationship'] !== 'InitPlan'
    && child['Parent Relationship'] !== 'SubPlan' && hasBoundedMerge(child)) ?? false;
}

/**
 * Materialize ordered packet groups from one repeatable-read snapshot. A held
 * cursor releases the snapshot on COMMIT, before path decoding or any handoff.
 * Return undefined before executing the query if the planner or data cannot
 * use bounded chronological runs.
 */
export async function holdScopedPackets(
  client: Pick<pg.PoolClient, 'query'>,
  settings: Pick<ReturnType<typeof regionRebuildSettings>, 'windowDays' | 'maxPackets' | 'statementTimeoutMs' | 'workMemKb'>,
): Promise<number | undefined> {
  const runSize = Math.min(settings.maxPackets, OBSERVATIONS_PER_RUN);
  const cutoff = (await client.query<{ from: string; through: string }>(
    `SELECT (transaction_timestamp() - make_interval(days => $1))::text AS "from",
            transaction_timestamp()::text AS through`, [settings.windowDays],
  )).rows[0]!;
  const values: string[] = [], runs: string[] = [];
  let lower = cutoff.from, count = 0;
  for (;;) {
    const comparison = runs.length ? '>=' : '>';
    const bounds = (await client.query<{ last: string | null; n: number }>(
      `SELECT max(time)::text AS last, count(*)::int AS n FROM (
           SELECT time FROM mesh.packets WHERE time ${comparison} $1 AND time <= $2
           ORDER BY time LIMIT $3
         ) AS bounded`, [lower, cutoff.through, runSize],
    )).rows[0]!;
    if (!bounds.last) break;
    if (runs.length === MAX_TIME_RUNS || (bounds.n === runSize && bounds.last === lower)) return undefined;
    const final = bounds.n < runSize;
    // Assign all boundary-time ties to the next run. A non-advancing boundary
    // uses the hash reader, which does not depend on distinct timestamps.
    count += bounds.n;
    values.push(lower, final ? cutoff.through : bounds.last);
    const scan = scopedObservations(
      `p.time ${comparison} $${values.length - 1}::timestamptz AND p.time ${final ? '<=' : '<'} $${values.length}::timestamptz`,
    );
    runs.push(`(WITH time_band AS MATERIALIZED (${scan}) SELECT * FROM time_band ORDER BY packet_hash)`);
    if (final) break;
    lower = bounds.last;
  }
  if (runs.length < 2) return undefined;

  await client.query('SAVEPOINT scoped_packet_plan');
  await client.query('SELECT ops.cap_region_cursor_temp()');
  await client.query("SELECT set_config('work_mem', $1, true)", [`${Math.max(64, Math.floor(settings.workMemKb / runs.length))}kB`]);
  await client.query('SET LOCAL enable_bitmapscan = on');
  await client.query('SET LOCAL max_parallel_workers_per_gather = 0');
  await client.query("SELECT set_config('statement_timeout', $1, true)", [`${settings.statementTimeoutMs}ms`]);
  const ordered = `SELECT * FROM (${runs.join(' UNION ALL ')}) AS time_runs ORDER BY packet_hash`;
  const statement = `DECLARE ${HELD_CURSOR} NO SCROLL CURSOR WITH HOLD FOR ${groupScopedObservations(ordered)}`;
  const plan = await client.query<{ 'QUERY PLAN': Array<{ Plan: PlanNode }> }>(
    `EXPLAIN (FORMAT JSON) ${statement}`, values,
  );
  if (!hasBoundedMerge(plan.rows[0]!['QUERY PLAN'][0]!.Plan)) {
    await client.query('ROLLBACK TO SAVEPOINT scoped_packet_plan');
    await client.query('RELEASE SAVEPOINT scoped_packet_plan');
    return undefined;
  }
  await client.query(statement, values);
  await client.query('RELEASE SAVEPOINT scoped_packet_plan');
  return count;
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
