import 'node:process';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import pg from 'pg';
import { randomUUID } from 'node:crypto';
import { observeWorkerOutcome } from '../metrics/workers.js';
import { PACKET_SCHEMA_SQL } from '../db/compression.js';
import { startWorkerMetrics } from './workerMetrics.js';

const { Pool } = pg;

function boundedEnvNumber(name: string, fallback: number, min: number, max: number): number {
  const value = Number(process.env[name]);
  return Number.isFinite(value) ? Math.min(max, Math.max(min, Math.trunc(value))) : fallback;
}

const INTERVAL_MS = boundedEnvNumber('PRIVACY_REMAT_INTERVAL_MS', 120_000, 1_000, 3_600_000);
export const MAX_ATTEMPTS = boundedEnvNumber('PRIVACY_REMAT_MAX_ATTEMPTS', 8, 1, 100);
const CHUNK_PAUSE_MS = boundedEnvNumber('PRIVACY_REMAT_CHUNK_PAUSE_MS', 500, 0, 60_000);
const CHUNK_STATEMENT_TIMEOUT_MS = boundedEnvNumber(
  'PRIVACY_REMAT_CHUNK_STATEMENT_TIMEOUT_MS', 900_000, 1_000, 3_600_000,
);

type Target = 'packets' | 'packet_paths';
type QueueRow = {
  id: string;
  node_id: string;
  network: string | null;
  target: Target;
  attempts: number;
  requested_at: Date;
  started_at: Date;
  claim_token: string;
};
type Chunk = { range_start: Date; range_end: Date; compact: boolean };

// Recheck only endpoints. A relay prefix never changes packet visibility.
const endpointPrivate = (alias: string) => `meshcore_path_matches_private(
  ${alias}.network, ${alias}.rx_node_id, ${alias}.src_node_id,
  ${alias}.path_hashes, ${alias}.path_hash_size_bytes)`;
const packetPrivate = `(${endpointPrivate('p')} OR
  (p.packet_type IS NOT DISTINCT FROM 4 AND
   COALESCE(p.payload->'appData'->>'name', p.payload->>'name', '') LIKE '%🚫%'))`;

function packetUpdateSql(compact: boolean) {
  const target = compact ? 'packet_store.maintenance_packets' : 'mesh.packets';
  const endpoint = compact
    ? '(p.rx_id = (SELECT packet_store.find_node($3)) OR p.src_id = (SELECT packet_store.find_node($3)))'
    : '(p.rx_node_id = $3 OR p.src_node_id = $3)';
  return `UPDATE ${target} p
   SET is_private = ${packetPrivate},
       visibility_ok = meshcore_path_is_valid(p.path_hashes,p.path_hash_size_bytes) IS TRUE AND NOT ${packetPrivate}
 WHERE p.time >= $1 AND p.time < $2
   AND ${endpoint}
   AND (p.network = $4 OR (p.network IN ('ukmesh','northeast','teesside')
        AND $4 IN ('ukmesh','northeast','teesside')))`;

}

const PATH_UPDATE_SQL = `UPDATE mesh.packet_paths path
   SET is_private = ${endpointPrivate('path')},
       visibility_ok = meshcore_path_is_valid(path.path_hashes,path.path_hash_size_bytes) IS TRUE
                       AND NOT ${endpointPrivate('path')}
 WHERE path.time >= $1 AND path.time < $2
   AND (path.rx_node_id = $3 OR path.src_node_id = $3)
   AND (path.network = $4 OR (path.network IN ('ukmesh','northeast','teesside')
        AND $4 IN ('ukmesh','northeast','teesside')))`;

export type PrivacyClaimReconciliation = {
  /** Rows whose lease had expired and are now retryable or terminally failed. */
  reclaimed: number;
  /** Reclaimed rows that had already used every attempt. */
  exhausted: number;
};

/**
 * Reclaim privacy-rematerialization rows abandoned by a dead worker.
 *
 * A worker crash leaves `status = 'processing'` with a `claim_token` that no
 * live process will ever clear. Ageing the claim out here is what stops that
 * row from blocking the queue forever. Rows that have attempts left return to
 * the normal failed/backoff path; rows that have exhausted `maxAttempts` stay
 * `failed` with a distinct `last_error` so they are visible as terminal
 * poison instead of being silently re-claimed.
 */
export async function reconcileAbandonedPrivacyClaims(
  pool: Pick<pg.Pool, 'query'>,
  maxAttempts: number = MAX_ATTEMPTS,
): Promise<PrivacyClaimReconciliation> {
  const result = await pool.query<{ attempts: number }>(`
    UPDATE ops.privacy_rematerialization_queue
       SET status = 'failed',
           claim_token = NULL,
           claim_expires_at = NULL,
           finished_at = NOW(),
           last_error = CASE
             WHEN attempts >= $1
               THEN 'worker lease expired; attempts exhausted (' || attempts || '/' || $1 || ')'
             ELSE 'worker lease expired'
           END
     WHERE status = 'processing'
       AND (claim_expires_at IS NULL OR claim_expires_at <= NOW())
     RETURNING attempts
  `, [maxAttempts]);
  return {
    reclaimed: result.rowCount ?? 0,
    exhausted: result.rows.filter((row) => row.attempts >= maxAttempts).length,
  };
}

async function claim(pool: pg.Pool, maxAttempts: number, leaseMs: number): Promise<QueueRow | null> {
  await reconcileAbandonedPrivacyClaims(pool, maxAttempts);
  const result = await pool.query<QueueRow>(`
    UPDATE ops.privacy_rematerialization_queue
       SET status = 'processing', started_at = NOW(), attempts = attempts + 1,
           finished_at = NULL, last_error = NULL, claim_token = $2,
           claim_expires_at = NOW() + ($3::text || ' milliseconds')::interval
     WHERE id = (
       SELECT id FROM ops.privacy_rematerialization_queue
        WHERE status = 'pending'
           OR (status = 'failed' AND attempts < $1
             AND finished_at < NOW() - (attempts * attempts || ' minutes')::interval)
        ORDER BY requested_at LIMIT 1 FOR UPDATE SKIP LOCKED
     )
     RETURNING id::text, node_id, network, target, attempts, requested_at, started_at, claim_token::text
  `, [maxAttempts, randomUUID(), leaseMs]);
  return result.rows[0] ?? null;
}

async function processChunk(pool: pg.Pool, row: QueueRow, chunk: Chunk, timeoutMs: number, leaseMs: number): Promise<void> {
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    const renewal = await pool.query(`UPDATE ops.privacy_rematerialization_queue
        SET claim_expires_at = NOW() + ($3::text || ' milliseconds')::interval
        WHERE id = $1 AND claim_token = $2 AND status = 'processing' AND claim_expires_at > NOW()`,
        [row.id, row.claim_token, leaseMs]);
    if (renewal.rowCount !== 1) throw new Error('PRIVACY_REMAT_CLAIM_LOST');

    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query("SET LOCAL lock_timeout = '5s'");
      await client.query(`SET LOCAL statement_timeout = '${timeoutMs}ms'`);
      await client.query('SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0');
      await client.query(row.target === 'packets' ? packetUpdateSql(chunk.compact) : PATH_UPDATE_SQL, [
        chunk.range_start, chunk.range_end, row.node_id, row.network,
      ]);
      await client.query('COMMIT');
      console.log(`[privacy-remat] chunk complete id=${row.id} target=${row.target} start=${new Date(chunk.range_start).toISOString()}`);
      observeWorkerOutcome('privacy_remat', 'chunk', 'success');
      return;
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      if (attempt === 3) throw error;
      observeWorkerOutcome('privacy_remat', 'chunk', 'retry');
      await delay(attempt * 1_000);
    } finally {
      client.release();
    }
  }
}

async function complete(pool: pg.Pool, row: QueueRow): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const completion = await client.query<{ status: string }>(`
      UPDATE ops.privacy_rematerialization_queue
         SET status = CASE WHEN requested_at <= started_at THEN 'done' ELSE 'pending' END,
             finished_at = CASE WHEN requested_at <= started_at THEN NOW() ELSE NULL END,
             last_error = NULL, claim_token = NULL, claim_expires_at = NULL
       WHERE id = $1 AND status = 'processing' AND claim_token = $2
         AND claim_expires_at > NOW()
       RETURNING status
    `, [row.id, row.claim_token]);
    if (completion.rowCount !== 1) throw new Error('PRIVACY_REMAT_CLAIM_LOST');

    // A re-request still needs a full pass. A node-scoped pass also cannot
    // repair an unrelated direct-prefix fence: carry materialization forward
    // only if it was current before this completion. Full convergence owns
    // recovery of a pre-existing gap (including a missing state row).
    if (completion.rows[0]?.status === 'done') await client.query(`
      WITH previous_generation AS MATERIALIZED (
        SELECT generation FROM ops.public_visibility_state
         WHERE singleton = TRUE FOR UPDATE
      ), next_generation AS (
        UPDATE ops.public_visibility_state visibility
           SET generation = visibility.generation + 1,
               updated_at = NOW()
          FROM previous_generation previous
         WHERE visibility.singleton = TRUE
         RETURNING visibility.generation, previous.generation AS previous_generation
      )
      UPDATE ops.packet_visibility_materialization_state materialized
         SET visibility_generation = next.generation, updated_at = NOW()
        FROM next_generation next
       WHERE materialized.singleton = TRUE
         AND materialized.visibility_generation = next.previous_generation
    `);
    await client.query('COMMIT');
    console.log(`[privacy-remat] pass complete id=${row.id} status=${completion.rows[0]?.status}`);
    observeWorkerOutcome('privacy_remat', 'pass', 'success');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function processNextPrivacyRematerialization(
  pool: pg.Pool,
  options: { maxAttempts?: number; chunkPauseMs?: number; chunkStatementTimeoutMs?: number } = {},
): Promise<boolean> {
  const timeoutMs = options.chunkStatementTimeoutMs ?? CHUNK_STATEMENT_TIMEOUT_MS;
  const leaseMs = timeoutMs + 120_000 + (options.chunkPauseMs ?? CHUNK_PAUSE_MS);
  const row = await claim(pool, options.maxAttempts ?? MAX_ATTEMPTS, leaseMs);
  if (!row) return false;
  console.log(`[privacy-remat] pass start id=${row.id} target=${row.target} attempt=${row.attempts}`);
  try {
    // Only the authoritative store is writable. During a storage backfill
    // both packet hypertables can contain a chunk with the same dates.
    const chunks = await pool.query<Chunk>(`
      SELECT range_start, range_end, hypertable_schema = 'packet_store' AS compact
        FROM timescaledb_information.chunks
       WHERE hypertable_name = $1
         AND hypertable_schema = CASE WHEN $1 = 'packets' THEN ${PACKET_SCHEMA_SQL} ELSE 'mesh' END
       ORDER BY range_start
    `, [row.target]);
    for (const [index, chunk] of chunks.rows.entries()) {
      await processChunk(pool, row, chunk, timeoutMs, leaseMs);
      if (index < chunks.rows.length - 1) await delay(options.chunkPauseMs ?? CHUNK_PAUSE_MS);
    }
    await complete(pool, row);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    await pool.query(`
      UPDATE ops.privacy_rematerialization_queue
         SET status = 'failed', last_error = $2, finished_at = NOW(),
             claim_token = NULL, claim_expires_at = NULL
       WHERE id = $1 AND status = 'processing' AND claim_token = $3
    `, [row.id, message.slice(0, 2_000), row.claim_token]);
    observeWorkerOutcome('privacy_remat', 'pass', 'failure');
    console.error(`[privacy-remat] pass failed id=${row.id} target=${row.target}: ${message}`);
  }
  return true;
}

async function main(): Promise<void> {
  startWorkerMetrics();
  const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    application_name: process.env['DATABASE_APPLICATION_NAME'] ?? 'meshcore-privacy-remat',
    max: 2,
    connectionTimeoutMillis: 5_000,
    idleTimeoutMillis: 30_000,
  });
  pool.on('error', (error) => console.error('[privacy-remat] pool error:', error.message));
  const shutdown = new AbortController();
  process.once('SIGTERM', () => shutdown.abort());
  process.once('SIGINT', () => shutdown.abort());
  try {
    while (!shutdown.signal.aborted) {
      try {
        await processNextPrivacyRematerialization(pool);
      } catch (error) {
        console.error('[privacy-remat] iteration failed:', error);
      }
      if (!shutdown.signal.aborted) {
        try { await delay(INTERVAL_MS, undefined, { signal: shutdown.signal }); }
        catch (error) {
          if (!shutdown.signal.aborted) throw error;
        }
      }
    }
  } finally {
    await pool.end();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error) => {
    console.error('[privacy-remat] fatal startup error:', error);
    process.exitCode = 1;
  });
}
