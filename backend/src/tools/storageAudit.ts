/** Read-only capacity inventory and comparable, data-free workload evidence. */
import { createHash } from 'node:crypto';
import pg from 'pg';
import { physicalTable } from '../db/compression.js';
import { compressionPolicy } from '../db/dataLifecycle.js';
import { pathLearningNetworksSql, pathLearningTrainingPacketsSql } from '../path-learning/rebuild.js';
import { getRecentPackets } from '../repositories/packetReads.js';
import { databaseUrlForRole } from '../platform/config/database.js';
import { networkFilters } from '../platform/query/networkFilters.js';
import { dailyPathTrendSql, rawPathTrendSql } from '../stats/pathTrend.js';

const connectionString = databaseUrlForRole('migrate');
if (!connectionString) throw new Error('MESHCORE_MIGRATE_DATABASE_URL or DATABASE_URL required');
const args = process.argv.slice(2);
if (args.length > 2 || (args[0] && !args[0].startsWith('--at=')) || (args[1] && args[1] !== '--queries-only')) {
  throw new Error('Usage: storageAudit [--at=ISO timestamp [--queries-only]]');
}
const until = args[0] ? new Date(args[0].slice(5)) : null;
if (until && !Number.isFinite(until.getTime())) throw new Error('Invalid --at value');
const client = new pg.Client({ connectionString, application_name: 'ukmesh-storage-audit', connectionTimeoutMillis: 5000 });
const rows = async (sql: string, params?: unknown[]) => (await client.query(sql, params)).rows;

async function inventory() {
  const packets = await physicalTable(client, compressionPolicy('packets'));
  const targets = [packets, 'mesh.packet_paths', 'core.node_status_samples',
    'core.node_neighbor_samples', 'mesh.ingest_observation_archive'];
  const hypertables = [];
  for (const target of targets) {
    const [schema, table] = target.split('.');
    const [sizes] = await rows('SELECT * FROM hypertable_detailed_size($1::regclass)', [target]);
    const [chunks] = await rows(`
      SELECT count(*)::integer AS chunks, count(*) FILTER (WHERE is_compressed)::integer AS compressed,
        coalesce(sum(pg_indexes_size(format('%I.%I', chunk_schema, chunk_name)::regclass))
          FILTER (WHERE is_compressed),0) AS residual_index_bytes
      FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2`, [schema, table]);
    hypertables.push({ target, ...sizes, ...chunks });
  }
  const indexes = await rows(`
    SELECT format('%I.%I', c.hypertable_schema, c.hypertable_name) AS target,
           CASE WHEN starts_with(s.indexrelname, c.chunk_name || '_')
             THEN substr(s.indexrelname, length(c.chunk_name)+2) ELSE s.indexrelname::text END AS name,
           split_part(pg_get_indexdef(s.indexrelid), ' USING ', 2) AS definition,
           sum(pg_relation_size(s.indexrelid)) AS bytes, sum(s.idx_scan) AS scans,
           sum(pg_relation_size(s.indexrelid)) FILTER (WHERE c.is_compressed) AS residual_bytes
      FROM timescaledb_information.chunks c
      JOIN pg_stat_user_indexes s ON s.schemaname=c.chunk_schema AND s.relname=c.chunk_name
     WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = ANY($1)
     GROUP BY 1,2,3 ORDER BY 1,4 DESC,2`, [targets]);
  const operational = await rows(`
    SELECT schemaname || '.' || relname AS target, n_live_tup AS estimated_rows,
      pg_total_relation_size(relid) AS total_bytes, pg_indexes_size(relid) AS index_bytes
      FROM pg_stat_user_tables WHERE schemaname = 'packet_store' OR
      (schemaname || '.' || relname) IN ('mesh.multibyte_path_facts','mesh.ingest_observation_ledger',
        'mesh.ingest_observation_tombstones','core.owner_packet_share_deliveries','ops.public_feed_deliveries',
        'ops.link_job_commits','analytics.stats_chart_snapshot_versions','analytics.path_days','mesh.packet_hourly_stats')
      ORDER BY 1`);
  const jobs = await rows(`
    SELECT job_id, hypertable_schema, hypertable_name, proc_name, scheduled,
           config->>'compress_after' AS compression, config->>'drop_after' AS retention
      FROM timescaledb_information.jobs WHERE job_id >= 1000 ORDER BY job_id`);
  const [database] = await rows(`SELECT pg_database_size(current_database()) AS bytes,
    current_setting('server_version') AS postgres, (SELECT extversion FROM pg_extension WHERE extname='timescaledb') AS timescale,
    (SELECT max(name) FROM public.schema_migrations) AS migration, stats_reset
    FROM pg_stat_database WHERE datname=current_database()`);
  return { database, hypertables, indexes, operational, jobs };
}

async function diversity(start: Date, end: Date) {
  const [sample] = await rows(`SELECT count(*) AS observations, count(DISTINCT rx_node_id) AS receivers,
    count(packet_uid) AS with_uid, count(DISTINCT packet_uid) AS uids, count(DISTINCT packet_hash) AS hashes,
    count(*) FILTER (WHERE packet_hash = upper(encode(packet_uid,'hex'))) AS hash_is_upper_uid,
    count(*) FILTER (WHERE raw_hex ~ '^([0-9A-F]{2})+$' OR raw_hex ~ '^([0-9a-f]{2})+$') AS binary_frames,
    count(*) FILTER (WHERE observation_id IS NULL) AS missing_observation_ids,
    avg(pg_column_size(payload))::integer AS average_payload_bytes
    FROM mesh.packets WHERE time > $1 AND time <= $2`, [start,end]);
  if (!Number(sample.observations)) throw new Error('empty 24-hour benchmark window');
  const [variants] = await rows(`WITH per_uid AS (
    SELECT packet_uid, count(*) AS receptions,
      count(DISTINCT (network,identity_version,packet_type,payload::text)) AS variants,
      count(DISTINCT raw_hex) AS frames
    FROM mesh.packets WHERE time > $1 AND time <= $2 AND packet_uid IS NOT NULL GROUP BY packet_uid)
    SELECT sum(variants) AS payload_variants, count(*) FILTER (WHERE variants > 1) AS multi_payload_uids,
      count(*) FILTER (WHERE frames > 1) AS multi_frame_uids, max(receptions) AS most_receptions
    FROM per_uid`, [start,end]);
  return { sample, variants };
}

async function workloads(end: Date) {
  const start = new Date(end.getTime() - 86_400_000);
  const profile = args[1] ? {} : await diversity(start,end);
  const probes: Record<string, unknown>[] = [];
  async function probe(name: string, execute: () => Promise<unknown[]>) {
    const elapsedMs = [];
    let sha256: string | undefined;
    let count = 0;
    for (let run = 0; run < 3; run++) {
      const before = performance.now();
      const result = await execute();
      elapsedMs.push(Math.round((performance.now() - before) * 10) / 10);
      const digest = createHash('sha256').update(JSON.stringify(result)).digest('hex');
      if (sha256 && sha256 !== digest) throw new Error('unstable results for ' + name);
      sha256 = digest;
      count = result.length;
    }
    probes.push({ name, count, sha256, elapsedMs });
  }
  // Replay the real API query against a historical five-minute window. Bounding
  // both ends is essential when later packets exist in the same restored copy.
  const recent = () => getRecentPackets(100, 'ukmesh', undefined, 'slim', undefined,
    async (sql, params = []) => {
      const at = '$' + (params.length + 1) + '::timestamptz';
      const replay = sql.replaceAll("p.time > NOW() - INTERVAL '5 minutes'", `p.time <= ${at} AND p.time > ${at} - INTERVAL '5 minutes'`);
      if (replay === sql) throw new Error('recent packet query no longer matches replay clock');
      return client.query(replay, [...params, end]);
    });
  await probe('api_recent_packets', recent);
  await probe('ml_networks', () => rows(pathLearningNetworksSql(), [start,end]));
  await probe('ml_training', () => rows(pathLearningTrainingPacketsSql('',false), [start,end,2000]));
  const [observer] = await rows(`SELECT rx_node_id FROM mesh.packets WHERE time > $1 AND time <= $2
    AND rx_node_id IS NOT NULL GROUP BY rx_node_id ORDER BY count(*) DESC, rx_node_id LIMIT 1`, [start,end]);
  if (observer) {
    await probe('privacy_endpoint', () => rows(`SELECT count(*) AS affected, count(*) FILTER (WHERE is_private) AS private
      FROM mesh.packets WHERE time > $1 AND time <= $2 AND (rx_node_id=$3 OR src_node_id=$3)`,
    [start,end,observer.rx_node_id]));
    if (await physicalTable(client,compressionPolicy('packets')) === 'packet_store.packets') {
      await probe('privacy_worker', () => rows(`SELECT count(*) AS affected, count(*) FILTER (WHERE is_private) AS private
        FROM packet_store.maintenance_packets WHERE time > $1 AND time <= $2
          AND (rx_id=(SELECT packet_store.find_node($3)) OR src_id=(SELECT packet_store.find_node($3)))`,
      [start,end,observer.rx_node_id]));
      if (probes.at(-1)?.sha256 !== probes.at(-2)?.sha256) throw new Error('maintenance endpoint results differ');
    }
  }
  await probe('historical_paths', () => rows(`SELECT network, count(*) AS paths,
      count(DISTINCT rx_node_id) AS receivers, sum(hop_count) AS hops
    FROM mesh.packet_paths WHERE time > $1 AND time <= $2
      AND public.meshcore_path_is_valid(path_hashes, path_hash_size_bytes)
      AND NOT public.meshcore_path_matches_private(network,rx_node_id,src_node_id,path_hashes,path_hash_size_bytes)
    GROUP BY network ORDER BY network`, [start,end]));
  const [days] = await rows("SELECT to_regclass('analytics.visible_path_days') IS NOT NULL AS installed");
  let savedDays;
  if (days.installed) {
    const filters = networkFilters('ukmesh');
    const [state] = await rows('SELECT generation FROM ops.public_visibility_state WHERE singleton');
    const params = [...filters.params,end,state.generation];
    const [summary] = await rows(`SELECT count(*)::integer AS covered FROM analytics.visible_path_days
      WHERE day::timestamptz >= $1::timestamptz - interval '168 hours'
        AND day::timestamptz + interval '24 hours' <= $1`,[end]);
    savedDays = summary.covered;
    await probe('path_trend_raw', () => rows(rawPathTrendSql('mesh.multibyte_path_facts',filters),params));
    await probe('path_trend_daily', () => rows(dailyPathTrendSql('ukmesh',filters),params));
    if (probes.at(-1)?.sha256 !== probes.at(-2)?.sha256) throw new Error('daily trend results differ');
  }
  return { start, end, ...profile, savedDays, probes };
}

try {
  await client.connect();
  await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL statement_timeout='300s'; SET LOCAL timezone='UTC'");
  const report = { recordedAt: new Date(), ...await inventory(), workloads: until ? await workloads(until) : undefined };
  await client.query('COMMIT');
  console.log(JSON.stringify(report, null, 2));
} finally {
  await client.end();
}
