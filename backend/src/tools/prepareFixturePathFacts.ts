import type { PoolClient } from 'pg';
import { MULTIBYTE_FACT_INPUT, multibyteFactBackfillSql } from '../stats/multibytePathFacts.js';

type Boundary = { at: string; observation_id: string | null };

/** Rebuild the retained interval atomically within the fixture's per-statement deadline. */
export async function prepareFixturePathFacts(
  client: Pick<PoolClient, 'query'>, start: Date, end: Date, generation: number, batchSize = 32_000,
): Promise<void> {
  if (!Number.isSafeInteger(batchSize) || batchSize < 1) throw new Error('invalid fixture fact batch size');
  await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
  try {
    await client.query("SET LOCAL lock_timeout = '5s'");
    const policy = await client.query(`SELECT v.generation
      FROM ops.public_visibility_state v JOIN ops.packet_visibility_materialization_state m USING (singleton)
      WHERE v.singleton AND v.generation = $1 AND m.visibility_generation = v.generation
        AND NOT EXISTS (SELECT 1 FROM ops.privacy_rematerialization_queue WHERE status IN ('pending','processing','failed'))
      FOR SHARE OF v, m`, [generation]);
    if (policy.rowCount !== 1) throw new Error('fixture visibility changed before path-fact preparation');

    // PostgreSQL timestamps retain microseconds. Keep them as text when carrying
    // a boundary between queries, and use the observation ID to break ties.
    const boundaries = await client.query<Boundary>(`SELECT time::text AS at, observation_id
      FROM (SELECT p.time, p.observation_id, row_number() OVER (ORDER BY p.time, p.observation_id) AS ordinal
            FROM mesh.packet_paths p WHERE ${MULTIBYTE_FACT_INPUT}) ranked
      WHERE ordinal % $3::bigint = 0 ORDER BY ordinal`, [start, end, batchSize]);
    let previous: Boundary = { at: start.toISOString(), observation_id: null };
    let total = 0;
    const write = multibyteFactBackfillSql('observations');
    for (const next of [...boundaries.rows, { at: end.toISOString(), observation_id: null }]) {
      const result = await client.query<{ affected_rows: number }>(write,
        [previous.at, next.at, generation, previous.observation_id, next.observation_id]);
      total += result.rows[0]!.affected_rows;
      previous = next;
    }
    // The existing upsert accumulates coverage but records the most recent
    // statement's count. Publish the full-window count with the final commit.
    const published = await client.query(`UPDATE mesh.multibyte_path_fact_state SET row_count = $1
      WHERE singleton AND visibility_generation = $2`, [total, generation]);
    if (published.rowCount !== 1) throw new Error('fixture path-fact coverage did not publish');
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  }
}
