import pg from 'pg';
import { databaseUrlForRole } from '../platform/config/database.js';
import { physicalTable, reconcileCompression, type CompressionOperation } from '../db/compression.js';
import {
  assertDataLifecycleGate,
  compressionPolicy,
  DATA_COMPRESSION_POLICIES,
  DATA_LIFECYCLE_POLICIES,
  lifecyclePolicy,
} from '../db/dataLifecycle.js';

const url = databaseUrlForRole('migrate');
if (!url) throw new Error('MESHCORE_MIGRATE_DATABASE_URL or DATABASE_URL is required');
const pool = new pg.Pool({
  connectionString: url, max: 1, application_name: 'meshcore-lifecycle',
  connectionTimeoutMillis: 5_000, statement_timeout: 900_000,
});
const query = pool.query.bind(pool);

function argValue(name: string): string | undefined {
  const prefix = `${name}=`;
  return process.argv.find((arg) => arg.startsWith(prefix))?.slice(prefix.length);
}

async function timescaleJobs(relation: string, retention: string | null, compression: string | null) {
  return (await query(
    `SELECT job_id, proc_name, scheduled,
            config->>'drop_after' AS drop_after,
            config->>'compress_after' AS compress_after,
            CASE WHEN proc_name = 'policy_retention'
                 THEN (config->>'drop_after')::interval = $3::interval
                 ELSE NULL END AS matches_current_retention,
            CASE WHEN proc_name = 'policy_compression'
                 THEN (config->>'compress_after')::interval = $4::interval
                 ELSE NULL END AS matches_current_compression
       FROM timescaledb_information.jobs
      WHERE hypertable_schema = $1 AND hypertable_name = $2
      ORDER BY job_id`,
    [...relation.split('.'), retention, compression],
  )).rows;
}

async function inventory(): Promise<void> {
  const version = await query<{ extversion: string }>(
    `SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'`,
  );
  console.log('[data-lifecycle] TimescaleDB', version.rows[0]?.extversion ?? 'unavailable');
  for (const policy of DATA_LIFECYCLE_POLICIES) {
    const relation = await physicalTable(pool, policy);
    const compression = DATA_COMPRESSION_POLICIES.find(candidate => candidate.table === policy.table)?.compressAfter ?? null;
    const result = await query<{
      expired_rows: string;
      oldest_at: string | null;
      newest_at: string | null;
      total_bytes: string;
    }>(
      `SELECT
         COUNT(*) FILTER (
           WHERE ${policy.timestampColumn} < NOW() - $1::interval
         )::text AS expired_rows,
         MIN(${policy.timestampColumn})::text AS oldest_at,
         MAX(${policy.timestampColumn})::text AS newest_at,
         (${policy.kind === 'hypertable' ? 'hypertable_size' : 'pg_total_relation_size'}($2::regclass)
          ${relation === 'packet_store.packets' ? `+ pg_total_relation_size('packet_store.bodies')
            + pg_total_relation_size('packet_store.nodes') + pg_total_relation_size('packet_store.topics')
            + COALESCE(pg_total_relation_size(to_regclass('packet_store.hash_aliases')),0)` : ''})::text AS total_bytes
       FROM ${relation}`,
      [policy.retention, relation],
    );
    let chunks: { expired_chunks: string; compressed_chunks: string } | null = null;
    if (policy.kind === 'hypertable') {
      chunks = await query<{ expired_chunks: string; compressed_chunks: string }>(
        `SELECT
           COUNT(*) FILTER (
             WHERE range_end < NOW() - $3::interval
           )::text AS expired_chunks,
           COUNT(*) FILTER (WHERE is_compressed)::text AS compressed_chunks
         FROM timescaledb_information.chunks
         WHERE hypertable_schema = $1
           AND hypertable_name = $2`,
        [...relation.split('.'), policy.retention],
      ).then((value) => value.rows[0] ?? {
        expired_chunks: '0',
        compressed_chunks: '0',
      });
    }
    console.log('[data-lifecycle] inventory', {
      table: policy.table,
      retention: policy.retention,
      compressAfter: compression,
      timescaleJobs: policy.kind === 'hypertable' ? await timescaleJobs(relation, policy.retention, compression) : [],
      exactExpiredRows: Number(result.rows[0]?.expired_rows ?? 0),
      expiredChunks: Number(chunks?.expired_chunks ?? 0),
      compressedChunks: Number(chunks?.compressed_chunks ?? 0),
      oldestAt: result.rows[0]?.oldest_at ?? null,
      newestAt: result.rows[0]?.newest_at ?? null,
      totalBytes: Number(result.rows[0]?.total_bytes ?? 0),
      featureImpact: policy.featureImpact,
    });
  }
  for (const policy of DATA_COMPRESSION_POLICIES) {
    if (DATA_LIFECYCLE_POLICIES.some((candidate) => candidate.table === policy.table)) continue;
    const relation = await physicalTable(pool, policy);
    const result = await query<{
      oldest_at: string | null;
      newest_at: string | null;
      total_bytes: string;
      compressed_chunks: string;
    }>(
      `SELECT MIN(time)::text AS oldest_at,
              MAX(time)::text AS newest_at,
              hypertable_size($1::regclass)::text AS total_bytes,
              (SELECT COUNT(*)::text
                 FROM timescaledb_information.chunks
                WHERE hypertable_schema = $2
                  AND hypertable_name = $3
                  AND is_compressed) AS compressed_chunks
         FROM ${relation}`,
      [relation, ...relation.split('.')],
    );
    console.log('[data-lifecycle] inventory', {
      table: policy.table,
      retention: null,
      compressAfter: policy.compressAfter,
      timescaleJobs: await timescaleJobs(relation, null, policy.compressAfter),
      compressedChunks: Number(result.rows[0]?.compressed_chunks ?? 0),
      oldestAt: result.rows[0]?.oldest_at ?? null,
      newestAt: result.rows[0]?.newest_at ?? null,
      totalBytes: Number(result.rows[0]?.total_bytes ?? 0),
      featureImpact: ['compression-only; packet path rows are never deleted'],
    });
  }
}

async function applyCompression(target: string, approval: string | undefined, operation: CompressionOperation): Promise<void> {
  assertDataLifecycleGate({
    action: 'compression',
    operation,
    target,
    approval,
  });
  const policy = compressionPolicy(target);
  const client = await pool.connect();
  try {
    const result = await reconcileCompression(client, policy, operation);
    console.log('[data-lifecycle] compression policy verified', result);
  } finally {
    client.release();
  }
}

async function applyRetention(target: string, approval: string | undefined): Promise<void> {
  assertDataLifecycleGate({
    action: 'retention',
    target,
    approval,
  });
  const policy = lifecyclePolicy(target);
  if (policy.kind === 'hypertable') {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query("SET LOCAL lock_timeout='5s'");
      await client.query("SELECT pg_advisory_xact_lock(hashtext('ukmesh:storage-maintenance'))");
      const relation = await physicalTable(client, policy);
      const installed = await client.query(
        'SELECT public.add_retention_policy($1::regclass,$2::interval,if_not_exists=>true) AS job_id',
        [relation, policy.retention],
      );
      // If the packet policy was missing during the swap, its cleanup job
      // starts paused. Only enable it alongside a newly installed policy.
      if (relation === 'packet_store.packets' && Number(installed.rows[0]?.job_id)>0) {
        const cleanup = await client.query(`SELECT public.alter_job(job_id,scheduled=>true)
          FROM timescaledb_information.jobs WHERE proc_schema='packet_store' AND proc_name='expire_bodies'`);
        if (cleanup.rowCount !== 1) throw new Error('expected one shared packet cleanup job');
      }
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  } else {
    console.log(
      '[data-lifecycle] row-table retention is enabled for bounded health-worker deletion',
      { table: policy.table, retention: policy.retention },
    );
  }
  console.log('[data-lifecycle] retention request complete, check existing job configuration in inventory', {
    table: policy.table,
    retention: policy.retention,
    restoreReceipt: process.env['DATA_LIFECYCLE_RESTORE_RECEIPT_PATH'],
  });
}

async function main(): Promise<void> {
  const operations = (['apply','resume','pause'] as const)
    .filter(name => process.argv.includes(`--${name}-compression`));
  const compression = operations[0];
  const retention = process.argv.includes('--apply-retention');
  if (operations.length > 1 || (compression && retention)) {
    throw new Error('choose one lifecycle action per invocation');
  }
  if (!compression && !retention) {
    await inventory();
    return;
  }
  const target = argValue('--target');
  if (!target) throw new Error('--target=<table> is required');
  const approval = argValue('--approve');
  if (compression) {
    compressionPolicy(target);
    await applyCompression(target, approval, compression);
  } else {
    lifecyclePolicy(target);
    await applyRetention(target, approval);
  }
}

main()
  .catch((error: unknown) => {
    console.error('[data-lifecycle] failed:', error instanceof Error ? error.message : error);
    process.exitCode = 1;
  })
  .finally(async () => {
    await pool.end();
  });
