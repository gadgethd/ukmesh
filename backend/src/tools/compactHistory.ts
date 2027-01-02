/** Opt-in after chart and delivery-history readers have been upgraded. */
import pg from 'pg';
import { databaseUrlForRole } from '../platform/config/database.js';
import { assertLocalDatabaseUrl } from './sampleData.js';

const [target, mode='plan', ...args] = process.argv.slice(2);
if (target === 'links' ? !['plan','index'].includes(mode)
    : (target !== 'facts' && target !== 'deliveries' && target !== 'charts') || !['plan','pack','schedule','pause'].includes(mode)) {
  throw new Error('Expected facts, deliveries or charts, then plan, pack, schedule or pause. For links use plan or index.');
}
if (mode !== 'plan' && args.shift() !== '--approve=' + mode + '-' + target) {
  throw new Error('--approve=' + mode + '-' + target + ' required');
}
const limit = mode === 'pack' && args[0]?.startsWith('--max-batches=')
  ? Number(args.shift()!.slice('--max-batches='.length)) : 1;
if (args.length || !Number.isInteger(limit) || limit < 1 || limit > 1000) {
  throw new Error('Invalid options or max-batches outside 1 to 1000');
}

const facts = target === 'facts';
const charts = target === 'charts';
const links = target === 'links';
const procedure = charts ? 'refresh_path_history' : 'compact_history';
const relation = links ? 'ops.link_job_commits' : charts ? 'analytics.path_days' : facts ? 'mesh.multibyte_path_facts' : 'core.owner_packet_share_deliveries';
const predicate = links ? "completed_at < now() - interval '180 days'" : charts ? `day < (now() AT TIME ZONE 'UTC')::date
  AND generation IS DISTINCT FROM (SELECT generation FROM ops.public_visibility_state WHERE singleton)` : facts ? 'decoded_node_ids IS NOT NULL AND array_ndims(decoded_node_ids)=1 AND array_lower(decoded_node_ids,1)=1'
  : "status IN ('succeeded','dead_lettered') AND NOT payload_reviewed AND payload_id IS NULL";
const indexes = facts
  ? [['multibyte_pending_keys_idx','observation_id',predicate]]
  : [['share_delivery_pending_review_idx','created_at,id',predicate], ['share_delivery_ref_idx','payload_id','payload_id IS NOT NULL']];
const connectionString = databaseUrlForRole('migrate') ?? '';
assertLocalDatabaseUrl(connectionString);
const client = new pg.Client({ connectionString, application_name:'ukmesh-history-maintenance',
  connectionTimeoutMillis:5000, statement_timeout:900_000 });

// Concurrent builds permit DML but must wait for earlier snapshots before
// marking the index valid. With a busy dashboard the ordinary five-second
// DDL budget can leave an invalid index even on a completely empty table.
async function buildConcurrentIndex(definition: string) {
  await client.query("SET lock_timeout='90s'");
  try {
    await client.query('CREATE INDEX CONCURRENTLY IF NOT EXISTS ' + definition);
  } finally {
    await client.query("SET lock_timeout='5s'");
  }
}

async function prepare() {
  if (charts) {
    // Release the trigger DDL lock before scanning any history.
    await client.query('SELECT packet_store.enable_path_days()');
    await client.query(`INSERT INTO analytics.path_days(day)
      SELECT DISTINCT (observed_at AT TIME ZONE 'UTC')::date FROM mesh.multibyte_path_facts
      ON CONFLICT DO NOTHING`);
    return;
  }
  for (const [name,columns,where] of indexes) {
    // Outside the schema migration and outside a transaction. A failed
    // concurrent build can leave an invalid index. Never silently use it.
    await buildConcurrentIndex(`${name} ON ${relation} (${columns}) WHERE ${where}`);
    const valid = await client.query(`SELECT 1 FROM pg_index WHERE indrelid=$1::regclass
      AND indexrelid=to_regclass($2) AND indisvalid AND indisready`,[relation,relation.split('.')[0]+'.'+name]);
    if (!valid.rowCount) throw new Error('missing or invalid maintenance index ' + name);
  }
  const constraints = facts ? ['multibyte_path_facts_check'] : ['share_delivery_payload_check','share_delivery_payload_fk'];
  for (const name of constraints) await client.query(`ALTER TABLE ${relation} VALIDATE CONSTRAINT ${name}`);
}

async function job() {
  if (links) return null; // The existing retention worker owns expiry.
  const result = await client.query(`SELECT job_id,scheduled,schedule_interval::text AS cadence
    FROM timescaledb_information.jobs WHERE proc_schema='packet_store' AND proc_name=$2
      AND config=jsonb_build_object($1::text,true)`,[target,procedure]);
  if (result.rows.length > 1) throw new Error('duplicate compaction jobs');
  return result.rows[0] ?? null;
}

try {
  await client.connect();
  await client.query("SET lock_timeout='5s'; SET search_path=pg_catalog,pg_temp");
  if (mode !== 'plan') {
    const lock = await client.query("SELECT pg_try_advisory_lock(hashtext('ukmesh:storage-maintenance')) AS ok");
    if (!lock.rows[0].ok) throw new Error('another storage operation is running');
  }
  if (mode === 'pack' || mode === 'schedule') await prepare();
  if (mode === 'index') {
    await buildConcurrentIndex(`link_job_completed_brin
      ON ops.link_job_commits USING brin(completed_at) WITH (pages_per_range=16)`);
  }
  const indexed = links ? (await client.query(`SELECT EXISTS(SELECT FROM pg_index i
      WHERE indrelid='ops.link_job_commits'::regclass AND indexrelid=to_regclass('ops.link_job_completed_brin')
        AND indisvalid AND indisready AND indpred IS NULL
        AND pg_get_indexdef(indexrelid) LIKE '% USING brin (completed_at)%') AS ok`)).rows[0].ok : undefined;
  if (mode === 'index' && !indexed) throw new Error('unexpected or invalid link completion index');
  let processed = 0;
  if (mode === 'pack') {
    for (let batch=0; batch < limit; batch++) {
      const call = charts ? 'refresh_path_day()' : facts ? 'pack_path_facts(5000)' : 'pack_deliveries(5000)';
      const { rows } = await client.query(`SELECT packet_store.${call} AS n`);
      processed += rows[0].n;
      if (rows[0].n < (charts ? 1 : 5000)) break;
    }
  }
  if (mode === 'schedule' || mode === 'pause') {
    const prior = await job();
    const enabled = mode === 'schedule';
    if (prior && prior.scheduled !== enabled) {
      await client.query('SELECT public.alter_job($1,scheduled=>$2)',[prior.job_id,enabled]);
    } else if (!prior && enabled) {
      await client.query(`SELECT public.add_job('packet_store.${procedure}',interval '1 minute',
        config=>jsonb_build_object($1::text,true))`,[target]);
    }
    if (!!(await job())?.scheduled !== enabled) throw new Error('job scheduling check failed');
  }
  const result = await client.query(`SELECT count(*) AS pending FROM ${relation} WHERE ${predicate}`);
  console.log(JSON.stringify({ target,mode,processed,pending:Number(result.rows[0].pending),indexed,job:await job() }));
} finally {
  await client.end();
}
