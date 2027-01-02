import type pg from 'pg';
import type { DataCompressionPolicy } from './dataLifecycle.js';

type CompressionJob = {
  job_id: number;
  scheduled: boolean;
  matches: boolean | null;
  by_creation: boolean;
  compress_after: string | null;
};

export const PACKET_SCHEMA_SQL = `CASE WHEN EXISTS (
  SELECT FROM pg_catalog.pg_class WHERE oid = to_regclass('mesh.packets') AND relkind = 'v'
) THEN 'packet_store' ELSE 'mesh' END`;

/** The compatibility view keeps the original name after the explicit storage cutover. */
export async function physicalTable(client: pg.Client | pg.Pool, policy: {
  table: string; qualifiedTable?: string;
}): Promise<string> {
  if (policy.table !== 'packets') return policy.qualifiedTable ?? policy.table;
  const result = await client.query<{ schema_name: string }>(`SELECT ${PACKET_SCHEMA_SQL} AS schema_name`);
  return result.rows[0]?.schema_name === 'packet_store' ? 'packet_store.packets' : 'mesh.packets';
}

async function readJob(client: pg.PoolClient, relation: string, age: string) {
  const result = await client.query<CompressionJob>(
    `SELECT job_id, scheduled, config->>'compress_after' AS compress_after,
            config ? 'compress_created_before' AS by_creation,
            (config->>'compress_after')::interval = $3::interval AS matches
       FROM timescaledb_information.jobs
      WHERE hypertable_schema=$1 AND hypertable_name=$2 AND proc_name='policy_compression'`,
    [...relation.split('.'), age],
  );
  if (result.rows.length > 1) throw new Error(`multiple compression jobs for ${relation}`);
  return result.rows[0];
}

export type CompressionOperation = 'apply' | 'resume' | 'pause';

/** Caller must pass the signed operator gate before opening this transaction. */
export async function reconcileCompression(
  client: pg.PoolClient,
  policy: DataCompressionPolicy,
  operation: CompressionOperation = 'apply',
) {
  const relation = await physicalTable(client, policy);
  const age = policy.compressAfter;
  await client.query('BEGIN');
  try {
    await client.query("SET LOCAL lock_timeout = '5s'");
    await client.query("SET LOCAL statement_timeout = '30s'");
    await client.query("SELECT pg_advisory_xact_lock(hashtext('ukmesh:storage-maintenance'))");
    const { rows } = await client.query<{ compression_enabled: boolean }>(
      `SELECT compression_enabled FROM timescaledb_information.hypertables
        WHERE hypertable_schema=$1 AND hypertable_name=$2`, relation.split('.'),
    );
    if (rows.length !== 1) throw new Error(`missing hypertable ${relation}`);
    // A schedule change must be independent of creating a policy, changing
    // the age or enabling the storage format on the hypertable.
    if (operation !== 'apply') {
      const job = await readJob(client, relation, age);
      if (!rows[0]!.compression_enabled || !job?.matches || job.by_creation) {
        throw new Error(`review the compression policy on ${relation} before changing its schedule`);
      }
      const scheduled = operation === 'resume';
      if (job.scheduled !== scheduled) {
        await client.query('SELECT public.alter_job($1, scheduled => $2)', [job.job_id, scheduled]);
      }
      const after = await readJob(client, relation, age);
      if (after?.job_id !== job.job_id || after.scheduled !== scheduled || !after.matches || after.by_creation) {
        throw new Error(`schedule verification failed for ${relation}`);
      }
      await client.query('COMMIT');
      return { relation, previous: job.compress_after, previouslyScheduled: job.scheduled, ...after };
    }
    // Changing the layout of existing compressed chunks is a separate operation.
    if (!rows[0]!.compression_enabled) {
      await client.query(`ALTER TABLE ${relation} SET (
        timescaledb.compress,
        timescaledb.compress_segmentby = '${policy.compressionSegmentBy}',
        timescaledb.compress_orderby = '${policy.compressionOrderBy}')`);
    }
    const before = await readJob(client, relation, age);
    if (!before) {
      await client.query('SELECT add_compression_policy($1::regclass, $2::interval)', [relation, age]);
    } else if (before.by_creation || !before.compress_after) {
      throw new Error(`unsupported compression clock on ${relation}`);
    } else if (!before.matches) {
      await client.query(
        `SELECT alter_job(job_id, config => config || jsonb_build_object('compress_after', $2::text))
           FROM timescaledb_information.jobs WHERE job_id=$1`, [before.job_id, age],
      );
    }
    const after = await readJob(client, relation, age);
    if (!after?.matches || after.by_creation || (before && (before.job_id !== after.job_id
        || before.scheduled !== after.scheduled))) throw new Error(`compression verification failed for ${relation}`);
    await client.query('COMMIT');
    return { relation, previous: before?.compress_after ?? null, ...after };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  }
}
