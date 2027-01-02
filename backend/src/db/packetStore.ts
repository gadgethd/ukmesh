import { readFileSync } from 'node:fs';
import type pg from 'pg';
import { resolveDbAssetPath } from './assets.js';

type Window = { start: Date; observations: string; copied: string; checked: string | null };
export const PACKET_STORE_MODES = ['plan','backfill','verify','rehearse','cutover','discard','path-indexes','path-residuals'] as const;
export type PacketStoreMode = (typeof PACKET_STORE_MODES)[number];
export type PacketStoreOptions = {
  mode: PacketStoreMode;
  maxWindows?: number;
  backupId?: string;
  from?: Date;
  recheck?: boolean;
  progress?: (start: Date, count: number) => void;
};

const HOUR = 3600000;
const migrationLock = "hashtext('ukmesh:storage-maintenance')";
const settings = `SET LOCAL statement_timeout = '300s';
  SET LOCAL lock_timeout = '5s';
  SET LOCAL timezone = 'UTC';
  SET LOCAL max_parallel_workers_per_gather = 0;
  SET LOCAL search_path = pg_catalog,pg_temp`;

async function preflight(client: pg.Client) {
  const result = await client.query<{ active: boolean; same_shape: boolean }>(`
    WITH columns AS (
      SELECT attrelid, array_agg(ROW(attname,atttypid,atttypmod,attcollation)::text ORDER BY attnum) AS shape
      FROM pg_attribute WHERE attrelid IN ('mesh.packets'::regclass, 'packet_store.read_packets'::regclass)
        AND attnum > 0 AND NOT attisdropped GROUP BY attrelid
    )
    SELECT EXISTS (SELECT 1 FROM packet_store.cutover) AS active, count(DISTINCT shape)=1 AS same_shape
    FROM columns`);
  if (!result.rows[0]?.same_shape) throw new Error('packet column shape differs from the compact projection');
  const active = result.rows[0].active;
  const primary = active ? 'packet_store' : 'mesh';
  const physical = await client.query(`
    SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema=$1 AND hypertable_name='packets'
      AND (SELECT relkind FROM pg_class WHERE oid='mesh.packets'::regclass)=$2`, [primary,active ? 'v' : 'r']);
  if (physical.rowCount !== 1) throw new Error('unexpected packet store state');
  return active;
}

async function verifyAliases(client: pg.Client) {
  const { rows } = await client.query(`
    SELECT EXISTS (
      SELECT FROM pg_trigger WHERE tgrelid='packet_store.packets'::regclass
        AND tgname='packets_note_hash_alias' AND tgenabled IN ('O','A')
        AND tgfoid='packet_store.note_hash_alias()'::regprocedure
    ) AND NOT EXISTS (
      SELECT FROM packet_store.packets p WHERE p.hash_bytes IS NOT NULL
        AND NOT EXISTS (
          SELECT FROM packet_store.hash_aliases a
          WHERE a.fingerprint=sha256(convert_to(packet_store.unpack_hex(p.hash_bytes),'UTF8'))
            AND a.last_observed>=p.time
        )
    ) AS complete`);
  if (!rows[0].complete) throw new Error('incomplete packet hash alias index');
}

async function windows(client: pg.Client) {
  // Include target-only windows. Expired, moved or deleted receptions must
  // not survive a retry simply because they vanished from the source.
  const result = await client.query<Window>(`
    WITH source AS (
      SELECT date_bin('1 hour',time,'2000-01-01 00:00Z') AS start, count(*) AS n FROM mesh.packets GROUP BY 1
    ), target AS (
      SELECT date_bin('1 hour',time,'2000-01-01 00:00Z') AS start, count(*) AS n FROM packet_store.packets GROUP BY 1
    )
    SELECT coalesce(source.start,target.start) AS start, coalesce(source.n,0)::text AS observations,
      coalesce(target.n,0)::text AS copied, w.observations::text AS checked
    FROM source FULL JOIN target USING (start)
    LEFT JOIN packet_store.copy_windows w ON w.window_start=coalesce(source.start,target.start)
    ORDER BY 1`);
  return result.rows;
}

function bounds(start: Date) {
  if (!Number.isFinite(start.getTime())) throw new Error('non-finite packet timestamp');
  return [start,new Date(start.getTime()+HOUR)];
}

/**
 * Exact binary row comparison with multiplicity. Count equality plus one-way
 * EXCEPT ALL proves both directions, even with null/repeated historical keys.
 * Use PostgreSQL's binary record, never a JS Date for a reception timestamp.
 */
async function verifyWindow(client: pg.Client, start: Date) {
  const result = await client.query<{ n: string; exact: boolean }>(`
    WITH source AS MATERIALIZED (
      SELECT record_send(p) AS bytes FROM mesh.packets p WHERE time >= $1 AND time < $2
    ), target AS MATERIALIZED (
      SELECT record_send(p) AS bytes FROM packet_store.read_packets p WHERE time >= $1 AND time < $2
    )
    SELECT (SELECT count(*) FROM source) AS n,
      (SELECT count(*) FROM source)=(SELECT count(*) FROM target)
      AND NOT EXISTS (SELECT bytes FROM source EXCEPT ALL SELECT bytes FROM target) AS exact`, bounds(start));
  return result.rows[0]!;
}

async function copyWindow(client: pg.Client, start: Date, recheck: boolean) {
  await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
  try {
    await client.query(settings);
    if (recheck) {
      const existing = await verifyWindow(client, start);
      if (existing.exact) {
        // Repair a missing alias independently. The packet row can be
        // byte-identical even if a previous partial restore lost the index.
        await client.query(`INSERT INTO packet_store.hash_aliases AS a(fingerprint,last_observed)
          SELECT sha256(convert_to(packet_store.unpack_hex(hash_bytes),'UTF8')),max(time)
          FROM packet_store.packets
          WHERE time >= $1 AND time < $2 AND hash_bytes IS NOT NULL GROUP BY 1
          ON CONFLICT (fingerprint) DO UPDATE SET last_observed=excluded.last_observed
            WHERE a.last_observed < excluded.last_observed`, bounds(start));
        await client.query('COMMIT');
        return Number(existing.n);
      }
    }
    // Never re-run the legacy ingest triggers, classification, outbox, facts,
    // ledger or rollups. Copy the stored values from this consistent snapshot.
    await client.query(`CREATE TEMP TABLE packet_batch ON COMMIT DROP AS
      SELECT p.*, packet_store.fingerprint(network,packet_uid,identity_version,packet_type,payload) AS fp
        FROM mesh.packets p WHERE time >= $1 AND time < $2`, bounds(start));
    await client.query(`ANALYZE pg_temp.packet_batch;
      INSERT INTO packet_store.nodes(node_id)
        SELECT k FROM (
          SELECT rx_node_id COLLATE "C" AS k FROM pg_temp.packet_batch
          UNION SELECT src_node_id COLLATE "C" FROM pg_temp.packet_batch
        ) AS ids WHERE k IS NOT NULL AND NOT EXISTS (SELECT FROM packet_store.nodes n WHERE n.node_id=k)
        ORDER BY k ON CONFLICT DO NOTHING;
      INSERT INTO packet_store.topics(topic)
        SELECT DISTINCT p.topic COLLATE "C" FROM pg_temp.packet_batch p
        WHERE NOT EXISTS (SELECT FROM packet_store.topics t WHERE t.topic=p.topic)
        ORDER BY 1 ON CONFLICT DO NOTHING;
      INSERT INTO packet_store.bodies AS b
        (fingerprint,network,packet_uid,identity_version,packet_type,payload,last_observed)
        SELECT DISTINCT ON (fp) fp,network,packet_uid,identity_version,packet_type,payload,time
        FROM pg_temp.packet_batch WHERE fp IS NOT NULL ORDER BY fp,time DESC
        ON CONFLICT (fingerprint) DO UPDATE SET last_observed=excluded.last_observed
        WHERE b.last_observed < excluded.last_observed AND b.network=excluded.network
          AND b.packet_uid=excluded.packet_uid AND b.identity_version=excluded.identity_version
          AND b.packet_type=excluded.packet_type AND b.payload::text COLLATE "C"=excluded.payload::text`);
    await client.query('DELETE FROM packet_store.packets WHERE time >= $1 AND time < $2', bounds(start));
    await client.query(`INSERT INTO packet_store.packets (
        time, observation_id, body_id, rx_id, src_id, topic_id, packet_type, route_type, hop_count, rssi, snr,
        advert_count, path_hash_size_bytes, frame_ciphertext_bytes, frame_payload_version,
        is_private, visibility_ok, network, topic_prefix, iata, hash_bytes, packet_uid, identity_version,
        identity_provenance, inline_payload, companion_sender, raw_frame, path_hashes, transport_codes,
        region_scope, frame_dest_hash, frame_source_hash, frame_sender_public_key)
      SELECT p.time,p.observation_id,b.id,rx.id,src.id,t.id,p.packet_type,p.route_type,p.hop_count,p.rssi,p.snr,
        p.advert_count,p.path_hash_size_bytes,p.frame_ciphertext_bytes,p.frame_payload_version,
        p.is_private,p.visibility_ok,p.network,p.topic_prefix,p.iata,packet_store.stored_hash(p.packet_hash,p.packet_uid),
        p.packet_uid,p.identity_version,p.identity_provenance,CASE WHEN b.id IS NULL THEN p.payload END,
        p.companion_sender,packet_store.pack_hex(p.raw_hex),p.path_hashes,p.transport_codes,p.region_scope,
        p.frame_dest_hash,p.frame_source_hash,p.frame_sender_public_key
      FROM pg_temp.packet_batch p
      LEFT JOIN packet_store.nodes rx ON rx.node_id=p.rx_node_id
      LEFT JOIN packet_store.nodes src ON src.node_id=p.src_node_id
      JOIN packet_store.topics t ON t.topic=p.topic
      LEFT JOIN packet_store.bodies b ON b.fingerprint=p.fp AND b.network=p.network AND b.packet_uid=p.packet_uid
        AND b.identity_version=p.identity_version AND b.packet_type=p.packet_type AND b.payload::text COLLATE "C"=p.payload::text
      ORDER BY p.time`);
    const checked = await verifyWindow(client, start);
    if (!checked.exact) throw new Error('packet round trip failed at ' + start.toISOString());
    await client.query(`INSERT INTO packet_store.copy_windows(window_start,observations,verified_at)
      VALUES ($1,$2,clock_timestamp()) ON CONFLICT (window_start) DO UPDATE SET
      observations=excluded.observations,verified_at=excluded.verified_at`, [start,checked.n]);
    await client.query('COMMIT');
    return Number(checked.n);
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  }
}

// A rolled-back decompression can strand large, empty secondary indexes.
// Limit each operation to one empty rowstore. Never decompress or reindex the
// compressed companion, nor assume a compressed chunk has no late arrivals.
async function rebuildEmptyPathIndexes(client: pg.Client) {
  await client.query('BEGIN');
  await client.query(settings);
  const eligible = `SELECT format('%I.%I',chunk_schema,chunk_name) AS name,
      pg_indexes_size(format('%I.%I',chunk_schema,chunk_name)::regclass) AS bytes
    FROM timescaledb_information.chunks
    WHERE hypertable_schema='mesh' AND hypertable_name='packet_paths' AND is_compressed
      AND pg_relation_size(format('%I.%I',chunk_schema,chunk_name)::regclass)=0
      AND pg_indexes_size(format('%I.%I',chunk_schema,chunk_name)::regclass)>=1048576`;
  const candidates = await client.query<{name:string;bytes:string}>(eligible+' ORDER BY bytes DESC,name');
  if (!candidates.rows.length) {
    await client.query('COMMIT');
    return { pendingAtStart:0, reclaimedBytes:0 };
  }
  const {name} = candidates.rows[0]!;
  await client.query(`LOCK TABLE ONLY ${name} IN SHARE MODE`);
  const locked = (await client.query(`SELECT * FROM (${eligible}) c WHERE name=$1`,[name])).rows[0];
  if (!locked) throw new Error('path chunk changed, recheck eligibility');
  await client.query(`REINDEX TABLE ${name}`);
  const { rows } = await client.query('SELECT pg_indexes_size($1::regclass) AS bytes',[name]);
  await client.query('COMMIT');
  return { pendingAtStart:candidates.rows.length, chunk:name, beforeBytes:Number(locked.bytes),
    afterBytes:Number(rows[0].bytes), reclaimedBytes:Number(locked.bytes)-Number(rows[0].bytes) };
}

export async function runPacketStore(client: pg.Client, options: PacketStoreOptions) {
  const { mode, maxWindows = 1, backupId } = options;
  if (!PACKET_STORE_MODES.includes(mode)) throw new Error('unknown storage operation');
  if (options.from && (mode !== 'backfill' || !Number.isFinite(options.from.getTime())
    || options.from.getTime() % HOUR !== 0)) throw new Error('from must be an exact UTC hour for backfill');
  if (mode === 'cutover' && (!backupId || !/^[a-zA-Z0-9_.:-]{8,160}$/.test(backupId))) {
    throw new Error('cutover requires a named backup');
  }
  if (!Number.isSafeInteger(maxWindows) || maxWindows < 1 || maxWindows > 4096) {
    throw new Error('max-windows must be between 1 and 4096');
  }
  const locked = await client.query(`SELECT pg_try_advisory_lock(${migrationLock}) AS ok`);
  if (!locked.rows[0].ok) throw new Error('another storage operation is running');
  try {
    const active = await preflight(client);
    if (mode === 'path-residuals') {
      if (!active) throw new Error('path index maintenance requires a completed packet migration');
      return { mode, active, ...await rebuildEmptyPathIndexes(client) };
    }
    if (mode === 'path-indexes') {
      if (!active) throw new Error('path indexes require a completed packet migration');
      await client.query('BEGIN');
      await client.query(settings);
      await client.query("SET LOCAL statement_timeout = '15min'");
      await client.query('LOCK TABLE mesh.packet_paths IN SHARE ROW EXCLUSIVE MODE');
      const state = await client.query(`SELECT count(*)::int AS indexes FROM pg_index i
        JOIN pg_class c ON c.oid=i.indexrelid
        WHERE i.indrelid='mesh.packet_paths'::regclass AND indisvalid AND indisready
          AND c.relname IN ('packet_paths_reception_uidx','packet_paths_legacy_uidx','packet_paths_brin')`);
      const applied = state.rows[0].indexes !== 3;
      if (applied) {
        await client.query("SELECT set_config('ukmesh.path_index_change', pg_current_xact_id()::text, true)");
        await client.query(readFileSync(resolveDbAssetPath('schema','packet-path-indexes.sql'),'utf8'));
      }
      await client.query('COMMIT');
      return { mode, active, applied };
    }
    if (active) {
      if (mode === 'discard') throw new Error('cannot discard the active packet store');
      const { rows } = await client.query('SELECT switched_at, verified_rows, backup_id FROM packet_store.cutover');
      if (mode !== 'verify') return { mode, active, receipt: rows[0] };
      // Once the old source is gone, check current reference integrity. This
      // is distinct from the pre-cutover comparison to the original bytes.
      await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      await client.query(settings);
      const integrity = await client.query(`SELECT count(*) AS n, count(*) FILTER (WHERE
        t.id IS NULL OR (p.rx_id IS NOT NULL AND rx.id IS NULL) OR (p.src_id IS NOT NULL AND src.id IS NULL)
        OR (p.body_id IS NOT NULL AND (b.id IS NULL OR b.last_observed < p.time
          OR (b.network,b.packet_uid,b.identity_version,b.packet_type)
          IS DISTINCT FROM (p.network,p.packet_uid,p.identity_version,p.packet_type)))) AS invalid
        FROM packet_store.packets p LEFT JOIN packet_store.nodes rx ON rx.id=p.rx_id
        LEFT JOIN packet_store.nodes src ON src.id=p.src_id LEFT JOIN packet_store.topics t ON t.id=p.topic_id
        LEFT JOIN packet_store.bodies b ON b.id=p.body_id`);
      if (Number(integrity.rows[0].invalid)) throw new Error('invalid packet store references');
      await verifyAliases(client);
      await client.query('COMMIT');
      return { mode, active, receipt: rows[0], referencesChecked: Number(integrity.rows[0].n) };
    }
    if (mode === 'discard') {
      await client.query('BEGIN');
      await client.query(settings);
      // Never truncate nodes. Historical analytics can reference the same
      // dictionary, even when a packet migration was abandoned.
      await client.query(`TRUNCATE packet_store.packets, packet_store.bodies,
        packet_store.copy_windows, packet_store.topics, packet_store.hash_aliases`);
      await client.query('COMMIT');
      return { mode, active };
    }
    const switching = mode === 'cutover' || mode === 'rehearse';
    await client.query(switching ? 'BEGIN' : 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await client.query(settings);
    if (switching) {
      // Re-read every source and target row while excluding writers. Plain
      // reads continue until the short transactional relation swap.
      await client.query(`LOCK TABLE mesh.packets, packet_store.packets, packet_store.bodies,
        packet_store.nodes, packet_store.topics, packet_store.hash_aliases IN SHARE ROW EXCLUSIVE MODE`);
    }
    const work = await windows(client);
    const pending = work.filter(w => w.observations !== w.copied || w.checked !== w.observations);
    const observations = work.reduce((n,w) => n + Number(w.observations), 0);
    const report = { mode, active, observations, windows: work.length, pendingAtStart: pending.length };
    if (mode === 'plan' || mode === 'backfill') {
      await client.query('COMMIT');
      if (mode === 'plan') return report;
      const eligible = (options.recheck ? work : pending).filter(w => !options.from || w.start >= options.from);
      const batch = eligible.slice(0, maxWindows);
      let checked = 0;
      for (const w of batch) {
        const n = await copyWindow(client, w.start, !!options.recheck);
        checked += n;
        options.progress?.(w.start,n);
      }
      return { ...report, processedWindows: batch.length, checked, next: eligible[batch.length]?.start ?? null };
    }
    let checked = 0;
    for (const w of work) {
      if (w.observations !== w.copied || !(await verifyWindow(client, w.start)).exact) {
        throw new Error('source differs at ' + w.start.toISOString() + ', recheck the backfill');
      }
      checked += Number(w.observations);
      options.progress?.(w.start,Number(w.observations));
    }
    await verifyAliases(client);
    if (switching) {
      await client.query("SELECT set_config('ukmesh.packet_store_verified', pg_current_xact_id()::text, true)");
      await client.query(readFileSync(resolveDbAssetPath('schema','packet-store-cutover.sql'),'utf8'));
      await client.query('INSERT INTO packet_store.cutover(backup_id,verified_rows) VALUES ($1,$2)',
        [backupId ?? 'rehearsal',checked]);
      if (!await preflight(client)) throw new Error('cutover verification failed');
    }
    await client.query(mode === 'rehearse' ? 'ROLLBACK' : 'COMMIT');
    return { ...report, active: mode === 'cutover', checked };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    await client.query(`SELECT pg_advisory_unlock(${migrationLock})`);
  }
}
