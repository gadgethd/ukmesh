import pg from 'pg';
import { analyticsConnectionOptions, analyticsStatementTimeoutMs, loadDatabaseConfig, databaseUrlForRole } from '../platform/config/database.js';
import { databaseOperation, dbExecutionDuration, dbQueriesTotal, dbQueryDuration, updateDbPoolMetrics } from '../metrics/database.js';
import { createIngestDatabase, ingestPoolOptions } from './ingestExecution.js';
import type { DatabaseQueryFn, StatementHint } from './contracts.js';
import { fixedPreparedStatement, preparedStatementForClient, type BoundedReadPreparationHint } from './preparedStatements.js';
import { checkoutDatabaseClient } from './poolCheckout.js';

/** Independent HTTP, analytics and ingest execution. Importing this definition reads no process configuration. */
export function createDatabaseRuntime(env: NodeJS.ProcessEnv) {
  const databaseConfig = loadDatabaseConfig(env);
  const analyticsOptions = analyticsConnectionOptions(env,
    databaseConfig.schema ? `-c search_path=${databaseConfig.schema},public` : undefined,
    // Detect a closed client while a long statement is still running, so aborts
    // release PostgreSQL locks even when the query has no rows to send yet.
    '-c client_connection_check_interval=1s');
  const { Pool } = pg;
  const pool = new Pool({
    connectionString: databaseUrlForRole('http', env),
    application_name: databaseConfig.applicationName,
    options: databaseConfig.schema ? `-c search_path=${databaseConfig.schema},public` : undefined,
    max: databaseConfig.poolMax,
    idleTimeoutMillis: databaseConfig.idleTimeoutMs,
    connectionTimeoutMillis: databaseConfig.connectionTimeoutMs,
    statement_timeout: databaseConfig.statementTimeoutMs,
    query_timeout: databaseConfig.statementTimeoutMs,
  });

  pool.on('error', (err) => {
    console.error('[db] unexpected pool error', err.message);
  });

  // Dedicated pool for long-running analytical queries.
  // Kept separate so slow analytics can never exhaust the OLTP pool and take down the API.
  const analyticsPool = new Pool({
    ...analyticsOptions,
    application_name: `${databaseConfig.applicationName}-analytics`,
    max: 2,
    idleTimeoutMillis: databaseConfig.idleTimeoutMs,
    connectionTimeoutMillis: databaseConfig.connectionTimeoutMs,
    statement_timeout: analyticsStatementTimeoutMs(databaseConfig.statementTimeoutMs),
    query_timeout: analyticsStatementTimeoutMs(databaseConfig.statementTimeoutMs),
  });

  analyticsPool.on('error', (err) => {
    console.error('[db] unexpected analytics pool error', err.message);
  });

  async function queryPool<T extends pg.QueryResultRow = pg.QueryResultRow>(
    targetPool: pg.Pool,
    poolName: 'oltp' | 'analytics',
    querySpec: string | pg.QueryConfig<unknown[]>,
    params?: unknown[],
    signal?: AbortSignal,
    readPreparation?: BoundedReadPreparationHint,
  ): Promise<pg.QueryResult<T>> {
    const startedAt = process.hrtime.bigint();
    let outcome = 'success';
    let executionStarted: bigint | undefined;
    try {
      updateDbPoolMetrics(poolName, targetPool);
      const execute = (target: pg.PoolClient) => {
        if (typeof querySpec !== 'string') return target.query<T>(querySpec);
        if (readPreparation === undefined) return target.query<T>(querySpec, params);
        return target.query<T>(preparedStatementForClient(target, readPreparation, querySpec, params));
      };
      signal?.throwIfAborted();
      const client = await checkoutDatabaseClient(targetPool, poolName);
      let destroyed = false;
      let abortedCleanup: (() => void) | undefined;
      const aborted = signal && new Promise<never>((_resolve, reject) => {
        const onAbort = () => {
          if (destroyed) return;
          destroyed = true;
          // node-postgres has no AbortSignal query API. Destroy this one
          // checked-out connection so it cannot be reused and
          // the analytics server detects the disconnect during execution.
          client.release(true);
          reject(
            signal.reason instanceof Error
              ? signal.reason
              : new Error('database query aborted'),
          );
        };
        signal.addEventListener('abort', onAbort, { once: true });
        abortedCleanup = () => signal.removeEventListener('abort', onAbort);
      });
      try {
        signal?.throwIfAborted();
        executionStarted = process.hrtime.bigint();
        const result = aborted ? await Promise.race([execute(client), aborted]) : await execute(client);
        signal?.throwIfAborted();
        return result;
      } finally {
        abortedCleanup?.();
        if (!destroyed) client.release();
      }
    } catch (error) {
      outcome = signal?.aborted ? 'aborted' : 'failure';
      throw error;
    } finally {
      const durationSeconds = Number(process.hrtime.bigint() - startedAt) / 1e9;
      dbQueriesTotal.inc({ pool: poolName, outcome });
      dbQueryDuration.observe({ pool: poolName, outcome }, durationSeconds);
      if (executionStarted !== undefined) dbExecutionDuration.observe({ pool: poolName, outcome,
        operation: databaseOperation(typeof querySpec === 'string' ? querySpec : querySpec.text) },
      Number(process.hrtime.bigint() - executionStarted) / 1e9);
      updateDbPoolMetrics(poolName, targetPool);
    }
  }

  async function query<T extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    params?: unknown[],
    signal?: AbortSignal,
    statement?: StatementHint,
  ): Promise<pg.QueryResult<T>> {
    return typeof statement === 'string'
      ? queryPool<T>(pool, 'oltp', fixedPreparedStatement(statement, text, params), undefined, signal)
      : queryPool<T>(pool, 'oltp', text, params, signal, statement);
  }

  async function withPoolTransaction<T>(
    targetPool: pg.Pool,
    poolName: 'oltp' | 'analytics',
    work: (transactionQuery: DatabaseQueryFn) => Promise<T>,
    signal?: AbortSignal,
  ): Promise<T> {
    signal?.throwIfAborted();
    const client = await checkoutDatabaseClient(targetPool, poolName);
    let discarded = false;
    const abort = () => { discarded = true; client.release(true); };
    signal?.addEventListener('abort', abort, {once: true});
    const execute = async <R extends pg.QueryResultRow>(text: string, params?: unknown[], statement?: StatementHint) => {
      const started = process.hrtime.bigint();
      let outcome = 'success';
      try {
        return statement !== undefined
          ? await client.query<R>(preparedStatementForClient(client, statement, text, params))
          : await client.query<R>(text, params);
      }
      catch (error) { outcome = 'failure'; throw error; }
      finally { dbExecutionDuration.observe({ pool: poolName, operation: databaseOperation(text), outcome },
        Number(process.hrtime.bigint() - started) / 1e9); }
    };
    const transactionQuery: DatabaseQueryFn = async <R extends pg.QueryResultRow = pg.QueryResultRow>(
      text: string,
      params?: unknown[],
      _signal?: AbortSignal,
      statement?: StatementHint,
    ) => {
      signal?.throwIfAborted();
      const result = await execute<R>(text, params, statement);
      return { rows: result.rows };
    };
    try {
      signal?.throwIfAborted();
      await execute('/* ukmesh:transaction */ BEGIN');
      const result = await work(transactionQuery);
      signal?.throwIfAborted();
      await execute('/* ukmesh:transaction */ COMMIT');
      return result;
    } catch (error) {
      if (!discarded) await execute('/* ukmesh:transaction */ ROLLBACK').catch(() => undefined);
      signal?.throwIfAborted();
      throw error;
    } finally {
      signal?.removeEventListener('abort', abort);
      if (!discarded) client.release();
    }
  }

  function withTransaction<T>(work: (transactionQuery: DatabaseQueryFn) => Promise<T>, signal?: AbortSignal): Promise<T> {
    return withPoolTransaction(pool, 'oltp', work, signal);
  }

  async function namedQuery<T extends pg.QueryResultRow = pg.QueryResultRow>(
    name: string,
    text: string,
    params?: unknown[],
    signal?: AbortSignal,
  ): Promise<pg.QueryResult<T>> {
    if (!/^[a-z0-9_-]{1,63}$/.test(name)) throw new Error('INVALID_PREPARED_STATEMENT_NAME');
    return queryPool<T>(pool, 'oltp', { name, text, values: params }, undefined, signal);
  }

  async function analyticsQuery<T extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    params?: unknown[],
    signal?: AbortSignal,
  ): Promise<pg.QueryResult<T>> {
    return queryPool<T>(analyticsPool, 'analytics', text, params, signal);
  }

  const analyticsBackfillQuery: DatabaseQueryFn = (text, params, signal) =>
    withPoolTransaction(analyticsPool, 'analytics', async transactionQuery => {
      // Keep the measured chart backfill floor local to the analytical
      // transaction and preserve higher administrator settings.
      await transactionQuery(`/* ukmesh:transaction */ SELECT set_config('work_mem',
        GREATEST(pg_size_bytes(current_setting('work_mem')) / 1024, 8192)::text || 'kB', true)`);
      return transactionQuery(text, params, signal);
    }, signal);

  const ingestPool = new pg.Pool(ingestPoolOptions(env));
  ingestPool.on('error', error => console.error('[ingest-db] unexpected pool error', error.message));
  const ingest = createIngestDatabase(ingestPool);
  let closing: Promise<void> | undefined;
  return {
    pool, analyticsPool, ingestPool, query, namedQuery, analyticsQuery, analyticsBackfillQuery, withTransaction,
    ingestQuery: ingest.query,
    withIngestTransaction: ingest.withTransaction,
    close(): Promise<void> {
      return closing ??= Promise.all([pool.end(), analyticsPool.end(), ingestPool.end()]).then(() => undefined);
    },
  };
}
export type DatabaseRuntime = ReturnType<typeof createDatabaseRuntime>;
