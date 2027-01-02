import type { DatabaseQueryFn } from './contracts.js';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { packetWriteStatement } from './preparedStatements.js';
import { boundedEnvInteger } from '../platform/config/boundedNumber.js';
import { packetBatchDedupeTotal, packetBatchDuration, packetBatchFlushTotal, packetBatchQueueDepth, packetBatchQueueWait, packetBatchRetryTotal, packetBatchSize, packetBatchWriterContentionTotal } from '../metrics/ingest.js';
import { privacyFilterTotal } from '../metrics/privacy.js';
import {
  PrivatePrefixCache,
  type PacketPrivacyClassification,
  type PacketPrivacyInput,
  type PrivatePrefixRow,
} from '../privacy/privatePrefixCache.js';
import { diagnosticSqlState, isPermanentPersistenceError } from '../platform/persistenceErrors.js';
import { observationIdentityKey } from './observationIdentity.js';
import { HOURLY_ROLLUP_KEY, HOURLY_ROLLUP_LAYOUT_SQL, HOURLY_ROLLUP_PRIVACY_KEY } from './hourlyRollup.js';

const MAX_BATCH_SIZE = 50;
// Flush without waiting for more traffic. Verified ACK packets from the same
// topic can accumulate in the bounded writer while the previous batch commits.
const FLUSH_INTERVAL_MS = boundedEnvInteger('MQTT_INGEST_FLUSH_MS', 0, 0, 1_000);
/**
 * Upper bound on entries waiting to be persisted. Reaching it refuses new
 * entries instead of growing without limit; the ingest layer treats the
 * refusal as a durable failure (no acknowledgement, broker redelivers).
 */
const MAX_QUEUE_DEPTH = boundedEnvInteger('MQTT_INGEST_QUEUE_MAX', 1_000, 1, 100_000);
const MAX_WRITE_ATTEMPTS = 7;
const RETRY_DELAYS_MS = [100, 250, 500, 1_000, 2_000, 4_000] as const;

const RETRYABLE_DATABASE_CODES = new Set([
  '08000', // connection_exception
  '08001', // sqlclient_unable_to_establish_sqlconnection
  '08003', // connection_does_not_exist
  '08004', // sqlserver_rejected_establishment_of_sqlconnection
  '08006', // connection_failure
  '08007', // transaction_resolution_unknown
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '53300', // too_many_connections
]);

export type PacketBatchInput = {
  receptionId?: string;
  forwardingJson?: string | null;
  packetUid?: string | null;
  identityVersion?: string | null;
  identityProvenance?: string | null;
  time: Date;
  packetHash: string;
  rxNodeId: string | null;
  srcNodeId: string | null;
  topic: string;
  topicPrefix: string;
  iata: string | null;
  packetType: number | null;
  routeType: number | null;
  hopCount: number | null;
  rssi: number | null;
  snr: number | null;
  payloadJson: string | null;
  companionSender: string | null;
  rawHex: string;
  advertCount: number | null;
  pathHashes: string[] | null;
  pathHashSizeBytes: number | null;
  network: string;
  transportCodes: string | null;
  regionScope: string | null;
  frameDestHash?: string | null;
  frameSourceHash?: string | null;
  frameSenderPublicKey?: string | null;
  framePayloadVersion?: number | null;
  frameCiphertextBytes?: number | null;
};

export type PacketBatchResult = {
  isPrivate: boolean;
  visibilityOk: boolean;
  alreadyPersisted?: boolean;
};

/** One packet for persistEntriesCore: batch input + optional stable observation identity. */
export type PersistEntry = {
  input: PacketBatchInput;
  observationId: string | null;
};

export type PersistRow = {
  already_persisted?: boolean;
  row_id: number;
  is_private: boolean;
  visibility_ok: boolean;
  prefix_cache_fresh: boolean;
  inserted_count: string;
};

export type QueryFn = DatabaseQueryFn;
export type TransactionRunner = <T>(work: (query: QueryFn) => Promise<T>) => Promise<T>;

type PendingPacket = {
  packet: PacketBatchInput;
  resolve: (result: PacketBatchResult) => void;
  reject: (error: unknown) => void;
  enqueuedNs: bigint;
};

let queryFn: QueryFn | null = null;
let transactionRunner: TransactionRunner | null = null;
let timer: NodeJS.Timeout | null = null;
let activeFlush: Promise<void> | null = null;
let draining = false;
const pending: PendingPacket[] = [];
let privatePrefixCache = new PrivatePrefixCache();
let privatePrefixRefresh: Promise<void> | null = null;

export function configurePacketBatch(query: QueryFn, transaction?: TransactionRunner): void {
  queryFn = query;
  transactionRunner = transaction ?? null;
  privatePrefixCache = new PrivatePrefixCache();
  privatePrefixRefresh = null;
}

/**
 * Admission-time classification for RAM-mode ingest: loads the cache once if
 * it has never been populated, then classifies against the shared cache
 * instance. The database re-classifies authoritatively at commit (fail-closed
 * fence), so a stale cache can only ever delay visibility, never leak.
 */
export async function classifyForAdmission(
  input: PacketPrivacyInput,
): Promise<PacketPrivacyClassification> {
  if (privatePrefixCache.currentGeneration < 1 && queryFn) {
    try {
      await refreshPrivatePrefixCache(queryFn);
    } catch (error) {
      console.error('[db] private prefix cache refresh failed', diagnosticSqlState(error));
    }
  }
  return privatePrefixCache.classify(input);
}

/**
 * Refresh the admission-time privacy cache. The RAM writer calls this on a
 * slow cadence so a node-privacy flip bounds the stale-cache window even
 * without traffic-driven refreshes; concurrent calls share one refresh.
 */
export async function refreshAdmissionPrivacyCache(): Promise<void> {
  if (!queryFn) return;
  await refreshPrivatePrefixCache(queryFn);
}

function refreshPrivatePrefixCache(query: QueryFn): Promise<void> {
  if (privatePrefixRefresh) return privatePrefixRefresh;
  const refresh = query<{
    generation: string;
    prefixes: PrivatePrefixRow[];
  }>(
    `SELECT visibility.generation::text AS generation,
            COALESCE(
              jsonb_agg(jsonb_build_object(
                'node_id', prefix.node_id,
                'network', prefix.network,
                'prefix_size_bytes', prefix.prefix_size_bytes,
                'prefix', prefix.prefix
              ) ORDER BY prefix.network, prefix.node_id, prefix.prefix_size_bytes)
                FILTER (WHERE prefix.node_id IS NOT NULL),
              '[]'::jsonb
            ) AS prefixes
       FROM ops.public_visibility_state visibility
       LEFT JOIN core.private_node_prefixes prefix ON TRUE
      WHERE visibility.singleton = TRUE
      GROUP BY visibility.generation`,
  ).then(({ rows }) => {
    const row = rows[0];
    const generation = Number(row?.generation);
    if (!row || !Number.isSafeInteger(generation) || generation < 1) {
      throw new Error('PRIVATE_PREFIX_CACHE_STATE_UNAVAILABLE');
    }
    privatePrefixCache.replace(generation, row.prefixes);
  }).finally(() => {
    if (privatePrefixRefresh === refresh) privatePrefixRefresh = null;
  });
  privatePrefixRefresh = refresh;
  return refresh;
}

function flushInBackground(): void {
  if (activeFlush) return;
  void flush().catch((error: unknown) => {
    console.error('[db] packet batch flush failed', diagnosticSqlState(error));
  });
}

function scheduleFlush(): void {
  if (timer) return;
  timer = setTimeout(() => {
    timer = null;
    flushInBackground();
  }, FLUSH_INTERVAL_MS);
  timer.unref();
}

let immediateScheduled = false;
function scheduleImmediateFlush(): void {
  if (immediateScheduled) return;
  immediateScheduled = true;
  // Let ready socket reads and their claim promises join the same write.
  setImmediate(() => {
    immediateScheduled = false;
    flushInBackground();
  });
}

export function isRetryableDatabaseError(error: unknown): boolean {
  if (typeof error === 'object' && error !== null && 'code' in error) {
    const code = (error as { code?: unknown }).code;
    if (typeof code === 'string' && RETRYABLE_DATABASE_CODES.has(code)) return true;
    // PostgreSQL also uses 57014 for an explicit cancellation. Retry only
    // the server's statement deadline, before a later batch can enter the ledger.
    if (code === '57014') {
      return error instanceof Error && error.message === 'canceling statement due to statement timeout';
    }
  }
  const message = error instanceof Error ? error.message : String(error);
  return /connection terminated|database system is not yet accepting connections|server closed the connection unexpectedly|connection reset|connection refused|could not connect|PACKET_BATCH_LOCK_BUSY/i.test(message);
}

export function retryDelay(attempt: number): number {
  return RETRY_DELAYS_MS[Math.min(attempt, RETRY_DELAYS_MS.length - 1)] ?? 4_000;
}

export function enqueuePacket(packet: PacketBatchInput): Promise<PacketBatchResult> {
  if (draining) return Promise.reject(new Error('PACKET_BATCH_DRAINING'));
  if (!queryFn) return Promise.reject(new Error('PACKET_BATCH_NOT_CONFIGURED'));
  if (pending.length >= MAX_QUEUE_DEPTH) {
    return Promise.reject(new Error('PACKET_BATCH_QUEUE_FULL'));
  }
  const result = new Promise<PacketBatchResult>((resolve, reject) => {
    pending.push({ packet, resolve, reject, enqueuedNs: process.hrtime.bigint() });
  });
  packetBatchQueueDepth.set(pending.length);
  // The active drain takes the next pending batch itself. Subscribing every
  // enqueue to the same rejected flush would log one failure hundreds of times.
  if (activeFlush) return result;
  if (FLUSH_INTERVAL_MS === 0) scheduleImmediateFlush();
  else if (pending.length >= MAX_BATCH_SIZE) flushInBackground();
  else scheduleFlush();
  return result;
}

/**
 * Collapse an identical envelope using the same reception identity as the
 * MQTT claim. Different signals, raw frames and timestamps must survive.
 */
function collapseDuplicatePackets(batch: PendingPacket[]): PendingPacket[] {
  if (batch.length < 2) return batch;
  const groups = new Map<string, PendingPacket[]>();
  const kept: PendingPacket[] = [];
  for (const item of batch) {
    let direction: 'rx' | 'tx' | null = null;
    if (item.packet.payloadJson) {
      try {
        const payload = JSON.parse(item.packet.payloadJson) as Record<string, unknown>;
        if (payload['direction'] === 'rx' || payload['direction'] === 'tx') direction = payload['direction'];
      } catch {
        // Invalid JSON belongs to SQL validation, not batch arbitration.
      }
    }
    const key = observationIdentityKey({
      receptionId: item.packet.receptionId,
      radio: { rawHex: item.packet.rawHex, rssi: item.packet.rssi, snr: item.packet.snr },
      packetHash: item.packet.packetHash,
      rxNodeId: item.packet.rxNodeId,
      topic: item.packet.topic,
      network: item.packet.network,
      hopCount: item.packet.hopCount,
      routeType: item.packet.routeType,
      pathHashes: item.packet.pathHashes,
      pathHashSizeBytes: item.packet.pathHashSizeBytes,
      direction,
    });
    const group = groups.get(key);
    if (group) group.push(item);
    else {
      groups.set(key, [item]);
      kept.push(item);
    }
  }
  if (kept.length === batch.length) return batch;
  let collapsed = 0;
  for (const group of groups.values()) {
    if (group.length < 2) continue;
    const first = group[0]!;
    const duplicates = group.slice(1);
    const resolveFirst = first.resolve;
    const rejectFirst = first.reject;
    first.resolve = (result) => {
      resolveFirst(result);
      for (const duplicate of duplicates) duplicate.resolve({ ...result });
    };
    first.reject = (error) => {
      rejectFirst(error);
      for (const duplicate of duplicates) duplicate.reject(error);
    };
    collapsed += duplicates.length;
  }
  packetBatchDedupeTotal.inc(collapsed);
  return kept;
}

export async function persistEntriesCore(
  entries: PersistEntry[],
  query: QueryFn,
  idempotent: boolean,
  transaction: TransactionRunner,
): Promise<PersistRow[]> {
  if (privatePrefixCache.currentGeneration < 1) {
    try {
      await refreshPrivatePrefixCache(query);
    } catch (error) {
      console.error('[db] private prefix cache refresh failed', diagnosticSqlState(error));
    }
  }

  const columnsPerRow = 35;
  const casts = [
    'int', 'uuid', 'timestamptz', 'text', 'text', 'text', 'text', 'text', 'text',
    'int', 'int', 'int', 'double precision', 'double precision', 'text', 'text',
    'text', 'int', 'text[]', 'int', 'text', 'text', 'text', 'bigint', 'boolean', 'boolean', 'jsonb',
    'text', 'text', 'text', 'text', 'text', 'text', 'int', 'int',
  ];
  if (casts.length !== columnsPerRow) throw new Error('PACKET_BATCH_CAST_MISMATCH');
  const params: unknown[] = [];
  const values = entries.map(({ input: packet, observationId }, rowIndex) => {
    const offset = rowIndex * columnsPerRow;
    const privacy = privatePrefixCache.classify({
      network: packet.network,
      rxNodeId: packet.rxNodeId,
      srcNodeId: packet.srcNodeId,
      pathHashes: packet.pathHashes,
      pathHashSizeBytes: packet.pathHashSizeBytes,
    });
    params.push(
      rowIndex,
      observationId,
      packet.time,
      packet.packetHash,
      packet.rxNodeId,
      packet.srcNodeId,
      packet.topic,
      packet.topicPrefix,
      packet.iata,
      packet.packetType,
      packet.routeType,
      packet.hopCount,
      packet.rssi,
      packet.snr,
      packet.payloadJson,
      packet.companionSender,
      packet.rawHex,
      packet.advertCount,
      packet.pathHashes,
      packet.pathHashSizeBytes,
      packet.network,
      packet.transportCodes,
      packet.regionScope,
      privacy.generation,
      privacy.isPrivate,
      privacy.pathIsValid,
      packet.forwardingJson ?? null,
      packet.packetUid ?? null,
      packet.identityVersion ?? null,
      packet.identityProvenance ?? null,
      packet.frameDestHash ?? null,
      packet.frameSourceHash ?? null,
      packet.frameSenderPublicKey ?? null,
      packet.framePayloadVersion ?? null,
      packet.frameCiphertextBytes ?? null,
    );
    const placeholders = Array.from(
      { length: columnsPerRow },
      (_, index) => `$${offset + index + 1}::${casts[index]}`,
    );
    return `(${placeholders.join(', ')})`;
  }).join(',\n');

  const candidateSource = idempotent ? 'novel_rows' : 'classified';
  // Stable upstream IDs are arbitrated by the ledger, preserving distinct
  // sightings even when all their observation fields match. The legacy
  // natural-identity fallback applies only to entries without an upstream ID.
  const idempotencyCte = idempotent
    ? `deduped AS MATERIALIZED (
         SELECT c.*,
                ROW_NUMBER() OVER (
                  PARTITION BY c.observation_id_in, c.time, c.packet_hash, c.rx_node_id, c.topic, c.network,
                               c.hop_count, c.route_type, c.path_hashes, c.path_hash_size_bytes, c.raw_hex, c.rssi, c.snr,
                               (c.payload::jsonb->>'direction')
                  ORDER BY c.row_id
                ) AS identity_rank
         FROM classified c
       ),
       novel_rows AS MATERIALIZED (
         SELECT d.*
         FROM deduped d
         WHERE d.identity_rank = 1
           AND (d.observation_id_in IS NOT NULL OR NOT EXISTS (
             SELECT 1
             FROM mesh.packets existing
             WHERE existing.time = d.time
               AND existing.packet_hash = d.packet_hash
               AND existing.rx_node_id IS NOT DISTINCT FROM d.rx_node_id
               AND existing.topic = d.topic
               AND existing.network = d.network
               AND existing.raw_hex IS NOT DISTINCT FROM d.raw_hex
               AND existing.rssi IS NOT DISTINCT FROM d.rssi
               AND existing.snr IS NOT DISTINCT FROM d.snr
               AND existing.hop_count IS NOT DISTINCT FROM d.hop_count
               AND existing.route_type IS NOT DISTINCT FROM d.route_type
               AND existing.path_hashes IS NOT DISTINCT FROM d.path_hashes
               AND existing.path_hash_size_bytes IS NOT DISTINCT FROM d.path_hash_size_bytes
               AND (existing.payload->>'direction') IS NOT DISTINCT FROM (d.payload::jsonb->>'direction')
           ))
       ),`
    : '';
  // The lock must be a separate command on the same transaction/client. In
  // Read Committed, the following mutation statement then receives a fresh
  // snapshot and sees a competing writer's committed observation.
  const rows = await transaction(async (txQuery) => {
    const lock = await txQuery<{ ok: boolean }>(
      "SELECT pg_try_advisory_xact_lock(hashtext('meshcore:packet-batch-writer')) AS ok",
    );
    if (lock.rows[0]?.ok !== true) {
      packetBatchWriterContentionTotal.inc();
      console.warn('[packet-batch] writer contention: another ingest writer holds the batch lock');
      throw new Error('PACKET_BATCH_LOCK_BUSY: another writer holds the packet batch lock');
    }
    // Read Committed snapshots are taken before row-lock waits. Acquire this
    // fence separately so classification sees a privacy change that just
    // committed; SHARE also conflicts with nonkey prefix-generation updates.
    const fence = await txQuery<{ hourly_rollup_layout: string }>(`
      SELECT generation, ${HOURLY_ROLLUP_LAYOUT_SQL} AS hourly_rollup_layout FROM ops.public_visibility_state
      WHERE singleton = TRUE FOR SHARE`);
    const layout = fence.rows[0]?.hourly_rollup_layout;
    if (layout === 'unsupported') throw new Error('Unsupported primary key or columns on mesh.packet_hourly_stats');
    const privacyRollup = layout === 'privacy';
    const hourlyKey = privacyRollup ? `${HOURLY_ROLLUP_KEY}, ${HOURLY_ROLLUP_PRIVACY_KEY}` : HOURLY_ROLLUP_KEY;
    const hourlyDimensions = privacyRollup ? ', is_private, path_is_valid AND NOT is_private' : '';
    const result = await txQuery<PersistRow>(
      `WITH current_visibility AS MATERIALIZED (
         SELECT generation
           FROM ops.public_visibility_state
          WHERE singleton = TRUE
          FOR SHARE
       ),
       privacy_remat_state AS MATERIALIZED (
         SELECT EXISTS (
           SELECT 1 FROM ops.privacy_rematerialization_queue
            WHERE status IN ('pending', 'processing', 'failed')
         ) AS active
       ),
       incoming (
         row_id, observation_id_in, time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix,
         iata, packet_type, route_type, hop_count, rssi, snr, payload, companion_sender, raw_hex,
         advert_count, path_hashes, path_hash_size_bytes, network, transport_codes, region_scope,
         prefix_cache_generation, classified_private, path_is_valid, forwarding_payload,
         packet_uid, identity_version, identity_provenance,
         frame_dest_hash, frame_source_hash, frame_sender_public_key,
         frame_payload_version, frame_ciphertext_bytes
       ) AS (VALUES ${values}),
       classified AS MATERIALIZED (
         SELECT i.*,
           COALESCE(i.observation_id_in, gen_random_uuid()) AS observation_id,
           CASE
             WHEN i.packet_type = 4 AND COALESCE(i.payload::jsonb->'appData'->>'name',
               i.payload::jsonb->>'name','') LIKE '%🚫%' THEN TRUE
             WHEN visibility.generation > 0 AND (
               remat.active OR i.prefix_cache_generation IS DISTINCT FROM visibility.generation
             ) THEN meshcore_path_matches_private(
               i.network, i.rx_node_id, i.src_node_id,
               i.path_hashes, i.path_hash_size_bytes
             )
             WHEN i.prefix_cache_generation = visibility.generation THEN i.classified_private
             ELSE TRUE
           END AS is_private,
           i.prefix_cache_generation = visibility.generation AS prefix_cache_fresh
         FROM incoming i
         CROSS JOIN current_visibility visibility
         CROSS JOIN privacy_remat_state remat
       ),
       ${idempotencyCte}
       candidate_rows AS MATERIALIZED (
         SELECT DISTINCT ON (observation_id) *
         FROM ${candidateSource}
         ORDER BY observation_id, row_id
       ),
       claimed AS (
         INSERT INTO mesh.ingest_observation_ledger
           (observation_id, observed_at, packet_hash, network, socket_event_id, socket_event_ms)
         SELECT observation_id, time, packet_hash, network,
                CASE WHEN path_is_valid AND NOT is_private
                     THEN forwarding_payload->'packet'->>'id' END,
                CASE WHEN path_is_valid AND NOT is_private
                     THEN (forwarding_payload->'packet'->>'ts')::bigint END
         FROM candidate_rows
         -- DISTINCT ON above arbitrates UUID reuse. Assign sequence values in
         -- writer admission order so socket cursors preserve each topic's FIFO.
         ORDER BY row_id
         ON CONFLICT (observation_id) DO NOTHING
         RETURNING observation_id
       ),
       new_rows AS MATERIALIZED (
         SELECT c.* FROM candidate_rows c
         JOIN claimed USING (observation_id)
       ),
       inserted AS (
         INSERT INTO mesh.packets (
           observation_id, time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix, iata,
           packet_type, route_type, hop_count, rssi, snr, payload, companion_sender, raw_hex,
           advert_count, path_hashes, path_hash_size_bytes, network, transport_codes,
           region_scope, is_private, visibility_ok, packet_uid, identity_version, identity_provenance,
           frame_dest_hash, frame_source_hash, frame_sender_public_key,
           frame_payload_version, frame_ciphertext_bytes
         )
         SELECT observation_id, time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix, iata,
                packet_type, route_type, hop_count, rssi, snr, payload::jsonb, companion_sender, raw_hex,
                advert_count, path_hashes, path_hash_size_bytes, network, transport_codes,
                region_scope, is_private, path_is_valid AND NOT is_private,
                CASE WHEN packet_uid IS NULL THEN NULL ELSE decode(packet_uid, 'hex') END,
                identity_version, identity_provenance,
                frame_dest_hash, frame_source_hash, frame_sender_public_key,
                frame_payload_version, frame_ciphertext_bytes
         FROM new_rows
         RETURNING 1
       ),
       forwarding_intents AS (
         INSERT INTO mesh.packet_forwarding_outbox (observation_id, payload)
         SELECT observation_id, forwarding_payload FROM new_rows
         WHERE forwarding_payload IS NOT NULL AND path_is_valid AND NOT is_private
           AND (EXISTS (SELECT 1 FROM core.owner_packet_share_rules rule
                        WHERE rule.node_id = new_rows.rx_node_id AND rule.enabled)
             OR EXISTS (SELECT 1 FROM core.owner_public_feed_nodes feed_node
                        JOIN core.owner_public_feed_settings setting USING (owner_username)
                        WHERE feed_node.node_id = new_rows.rx_node_id AND setting.enabled))
         ON CONFLICT (observation_id) DO NOTHING
         RETURNING 1
       ),
       path_inserted AS (
         INSERT INTO mesh.packet_paths (
           time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix,
           route_type, hop_count, rssi, snr, path_hashes, path_hash_size_bytes,
           is_private, visibility_ok, network, observation_id, packet_uid
         )
         SELECT time, packet_hash, rx_node_id, src_node_id, topic, topic_prefix,
                route_type, hop_count, rssi, snr, path_hashes, path_hash_size_bytes,
                is_private, path_is_valid AND NOT is_private, network, observation_id,
                CASE WHEN packet_uid IS NULL THEN NULL ELSE decode(packet_uid, 'hex') END
         FROM new_rows
         WHERE path_hashes IS NOT NULL AND path_hash_size_bytes > 1
         ON CONFLICT DO NOTHING
         RETURNING 1
       ),
       observer_updates AS (
         INSERT INTO core.nodes (
           node_id, iata, observer_iata, last_seen, last_rx_at, is_online,
           network, last_mqtt_observer_seen_at
         )
         SELECT DISTINCT ON (rx_node_id)
           rx_node_id, iata, iata, time, time, TRUE, network, time
         FROM new_rows
         WHERE rx_node_id IS NOT NULL AND rx_node_id <> ''
         ORDER BY rx_node_id, time DESC
         ON CONFLICT (node_id) DO UPDATE SET
           last_rx_at = GREATEST(nodes.last_rx_at, EXCLUDED.last_rx_at),
           iata = COALESCE(EXCLUDED.iata, nodes.iata),
           observer_iata = COALESCE(EXCLUDED.observer_iata, nodes.observer_iata),
           last_seen = GREATEST(nodes.last_seen, EXCLUDED.last_seen),
           network = CASE
             WHEN EXCLUDED.network = 'test' THEN 'test'
             WHEN EXCLUDED.network IN ('ukmesh', 'teesside') THEN EXCLUDED.network
             ELSE EXCLUDED.network
           END,
           last_mqtt_observer_seen_at = GREATEST(
             nodes.last_mqtt_observer_seen_at,
             EXCLUDED.last_mqtt_observer_seen_at
           ),
           is_online = TRUE
         RETURNING 1
       ),
       network_sightings AS (
         INSERT INTO core.node_network_sightings
           (node_id, network, first_seen_at, last_seen_at)
         SELECT src_node_id, network, MIN(time), MAX(time)
         FROM new_rows
         WHERE src_node_id IS NOT NULL
           AND src_node_id <> ''
           AND network <> 'test'
         GROUP BY src_node_id, network
         ON CONFLICT (node_id, network) DO UPDATE SET
           first_seen_at = LEAST(
             core.node_network_sightings.first_seen_at,
             EXCLUDED.first_seen_at
           ),
           last_seen_at = GREATEST(
             core.node_network_sightings.last_seen_at,
             EXCLUDED.last_seen_at
           )
         RETURNING 1
       ),
       daily_candidates AS (
         SELECT DISTINCT ON (network, time::date)
           network,
           time::date AS day,
           hop_count,
           packet_hash,
           time
         FROM new_rows
         WHERE path_is_valid
           AND NOT is_private
           AND hop_count IS NOT NULL
         ORDER BY network, time::date, hop_count DESC, row_id ASC
       ),
       daily_updates AS (
         INSERT INTO mesh.packet_daily_stats
           (network, day, max_hop_count, max_hop_hash, max_hop_seen_at, updated_at)
         SELECT network, day, hop_count, packet_hash, time, NOW()
         FROM daily_candidates
         ON CONFLICT (network, day) DO UPDATE SET
           max_hop_count = EXCLUDED.max_hop_count,
           max_hop_hash = EXCLUDED.max_hop_hash,
           max_hop_seen_at = EXCLUDED.max_hop_seen_at,
           updated_at = NOW()
         WHERE mesh.packet_daily_stats.max_hop_count IS NULL
            OR EXCLUDED.max_hop_count > mesh.packet_daily_stats.max_hop_count
         RETURNING 1
       ),
       hourly_updates AS (
         INSERT INTO mesh.packet_hourly_stats (
           ${hourlyKey}${privacyRollup ? ', visibility_generation' : ''}, packet_count,
           rssi_sum, rssi_count, snr_sum, snr_count, updated_at
         )
         SELECT
           network,
           date_trunc('hour', time),
           COALESCE(packet_type, -1),
           COALESCE(hop_count, -1),
           COALESCE(route_type, -1),
           COALESCE(NULLIF(TRIM(transport_codes), ''), ''),
           COALESCE(NULLIF(TRIM(region_scope), ''), '')${hourlyDimensions}${privacyRollup ? ', (SELECT generation FROM current_visibility)' : ''},
           COUNT(*)::bigint,
           COALESCE(SUM(rssi), 0)::double precision,
           COUNT(rssi)::bigint,
           COALESCE(SUM(snr), 0)::double precision,
           COUNT(snr)::bigint,
           NOW()
         FROM new_rows
         WHERE (network = 'test' OR topic_prefix <> 'meshcore-test')
         GROUP BY
           network,
           date_trunc('hour', time),
           COALESCE(packet_type, -1),
           COALESCE(hop_count, -1),
           COALESCE(route_type, -1),
           COALESCE(NULLIF(TRIM(transport_codes), ''), ''),
           COALESCE(NULLIF(TRIM(region_scope), ''), '')${hourlyDimensions}
         ON CONFLICT (
           ${hourlyKey}
         ) DO UPDATE SET
           packet_count = mesh.packet_hourly_stats.packet_count + EXCLUDED.packet_count,
           rssi_sum = mesh.packet_hourly_stats.rssi_sum + EXCLUDED.rssi_sum,
           rssi_count = mesh.packet_hourly_stats.rssi_count + EXCLUDED.rssi_count,
           snr_sum = mesh.packet_hourly_stats.snr_sum + EXCLUDED.snr_sum,
           snr_count = mesh.packet_hourly_stats.snr_count + EXCLUDED.snr_count,${privacyRollup ? `
           visibility_generation = LEAST(mesh.packet_hourly_stats.visibility_generation, EXCLUDED.visibility_generation),` : ''}
           updated_at = NOW()
         RETURNING 1
       ),
       packet_region_updates AS (
         INSERT INTO core.observer_region_packet_sightings
           (network, iata, packet_hash, first_seen, last_seen)
         SELECT network, iata, packet_hash, MIN(time), MAX(time)
         FROM new_rows
         WHERE network <> 'test'
           AND path_is_valid
           AND NOT is_private
           AND iata IS NOT NULL
           AND iata <> ''
           AND packet_hash <> ''
           AND rx_node_id ~ '^[0-9A-Fa-f]{64}$'
         GROUP BY network, iata, packet_hash
         ON CONFLICT (network, iata, packet_hash) DO UPDATE SET
           first_seen = LEAST(
             observer_region_packet_sightings.first_seen,
             EXCLUDED.first_seen
           ),
           last_seen = GREATEST(
             observer_region_packet_sightings.last_seen,
             EXCLUDED.last_seen
           )
         RETURNING 1
       ),
       observer_region_updates AS (
         INSERT INTO core.observer_region_observer_sightings
           (network, iata, rx_node_id, first_seen, last_seen)
         SELECT network, iata, rx_node_id, MIN(time), MAX(time)
         FROM new_rows
         WHERE network <> 'test'
           AND path_is_valid
           AND NOT is_private
           AND iata IS NOT NULL
           AND iata <> ''
           AND rx_node_id ~ '^[0-9A-Fa-f]{64}$'
         GROUP BY network, iata, rx_node_id
         ON CONFLICT (network, iata, rx_node_id) DO UPDATE SET
           first_seen = LEAST(
             observer_region_observer_sightings.first_seen,
             EXCLUDED.first_seen
           ),
           last_seen = GREATEST(
             observer_region_observer_sightings.last_seen,
             EXCLUDED.last_seen
           )
         RETURNING 1
       )
       SELECT row_id, is_private, path_is_valid AND NOT is_private AS visibility_ok,
              prefix_cache_fresh,
              observation_id_in IS NOT NULL AND NOT EXISTS (
                SELECT FROM new_rows n WHERE n.row_id = classified.row_id
              ) AS already_persisted,
              (SELECT COUNT(*) FROM inserted) AS inserted_count,
              (SELECT COUNT(*) FROM observer_updates) AS observer_update_count,
              (SELECT COUNT(*) FROM network_sightings) AS network_sighting_count,
              (SELECT COUNT(*) FROM daily_updates) AS daily_update_count,
              (SELECT COUNT(*) FROM hourly_updates) AS hourly_update_count,
              (SELECT COUNT(*) FROM packet_region_updates) AS packet_region_update_count,
              (SELECT COUNT(*) FROM observer_region_updates) AS observer_region_update_count
       FROM classified
       ORDER BY row_id`,
      params,
      undefined,
      packetWriteStatement(entries.length, idempotent, privacyRollup),
    );
    if (result.rows.length !== entries.length) throw new Error('PACKET_BATCH_RESULT_MISMATCH');
    return result.rows;
  });
  if (rows.some((row) => !row.prefix_cache_fresh)) {
    void refreshPrivatePrefixCache(query).catch((error: unknown) => {
      console.error('[db] private prefix cache refresh failed', diagnosticSqlState(error));
    });
  }
  return rows;
}

async function writeBatch(batch: PendingPacket[], idempotent: boolean): Promise<void> {
  const query = queryFn;
  if (!query) throw new Error('PACKET_BATCH_NOT_CONFIGURED');
  const transaction = transactionRunner;
  if (!transaction) throw new Error('PACKET_BATCH_TRANSACTION_NOT_CONFIGURED');
  const rows = await persistEntriesCore(
    batch.map(({ packet }) => ({ input: packet, observationId: packet.receptionId ?? null })),
    query,
    idempotent,
    transaction,
  );
  const settledAt = process.hrtime.bigint();
  for (const row of rows) {
    const item = batch[row.row_id];
    if (item) {
      packetBatchQueueWait.observe(Number(settledAt - item.enqueuedNs) / 1e9);
    }
    privacyFilterTotal.inc({
      operation: 'packet_ingest',
      outcome: row.visibility_ok ? 'public' : (row.is_private ? 'private' : 'invalid'),
    });
    batch[row.row_id]?.resolve({
      ...(row.already_persisted ? { alreadyPersisted: true } : {}),
      isPrivate: Boolean(row.is_private),
      visibilityOk: Boolean(row.visibility_ok),
    });
  }
}

async function writeBatchWithRetry(batch: PendingPacket[]): Promise<void> {
  const startedAt = process.hrtime.bigint();
  packetBatchSize.observe(batch.length);
  let lastError: unknown;

  for (let attempt = 0; attempt < MAX_WRITE_ATTEMPTS; attempt += 1) {
    try {
      await writeBatch(batch, attempt > 0);
      packetBatchFlushTotal.inc({ outcome: 'success' });
      packetBatchDuration.observe(
        { outcome: 'success' },
        Number(process.hrtime.bigint() - startedAt) / 1e9,
      );
      return;
    } catch (error) {
      if (batch.length > 1 && isPermanentPersistenceError(error)) {
        // Isolate bad rows from valid neighbours in the rolled-back batch.
        for (const item of batch) {
          // The single-row attempt settles its own waiter on either outcome.
          // Preserve the submission order when a transaction must be split.
          try { await writeBatchWithRetry([item]); } catch { /* Continue with the next independent row. */ }
        }
        return;
      }
      lastError = error;
      const retriesRemaining = attempt < MAX_WRITE_ATTEMPTS - 1;
      if (!retriesRemaining || !isRetryableDatabaseError(error)) break;
      packetBatchRetryTotal.inc();
      await new Promise((resolve) => setTimeout(resolve, retryDelay(attempt)));
    }
  }

  for (const item of batch) item.reject(lastError);
  packetBatchFlushTotal.inc({ outcome: 'failure' });
  packetBatchDuration.observe(
    { outcome: 'failure' },
    Number(process.hrtime.bigint() - startedAt) / 1e9,
  );
  throw lastError;
}

export function flush(): Promise<void> {
  if (timer) {
    clearTimeout(timer);
    timer = null;
  }
  if (activeFlush) return activeFlush;

  activeFlush = (async () => {
    while (pending.length > 0) {
      const batch = collapseDuplicatePackets(pending.splice(0, MAX_BATCH_SIZE));
      await writeBatchWithRetry(batch);
      // Settling the previous write releases ordered MQTT handlers. Let their
      // successors submit before taking a partially filled batch from the queue.
      if (FLUSH_INTERVAL_MS === 0 && pending.length > 0 && pending.length < MAX_BATCH_SIZE) await nextTurn();
    }
  })().finally(() => {
    activeFlush = null;
    packetBatchQueueDepth.set(pending.length);
    if (pending.length > 0) scheduleFlush();
  });
  return activeFlush;
}

export async function closePacketBatch(): Promise<void> {
  draining = true;
  await flush();
}
