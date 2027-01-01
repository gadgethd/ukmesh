import { checkPublicChannel } from './publicChannelCheck.js';
import { ENCRYPTED_CHANNEL } from './encrypted.js';
import type { QueryResultRow } from 'pg';
import { analyticsQuery, pool } from '../db/runtime.js';
import { UKMESH_NETWORKS } from '../networks.js';
import { normalizeMessage } from './normalize.js';
import type { Incident, IncidentStatus, MessageRecord, ObserverObservation, OriginEstimate } from './types.js';
import type { PublicIncident } from './sanitize.js';
import type { SpamMessageConfig } from './config.js';
import { reportSpamAnalysisTruncation } from './limits.js';
import { publicPacketPrivacySql } from '../platform/query/networkFilters.js';
import {
  assertAnalysisPublicationLease,
  type AnalysisPublicationHandle,
} from '../analysis/publicationFence.js';

// ---------------------------------------------------------------------------
// Persistence layer for message-spam detection.
//
// Reads decoded messages and opaque group-text patterns out of the existing `packets` hypertable and
// writes derived incidents into `analytics.spam_message_incidents` / `_members`.
// ---------------------------------------------------------------------------

const NETWORKS: readonly string[] = UKMESH_NETWORKS;

/** Minimal SQL executor so privacy-critical reads are unit-testable without a database. */
export type SpamSqlQuery = <T extends QueryResultRow = QueryResultRow>(
  text: string,
  params?: unknown[],
  signal?: AbortSignal,
) => Promise<{ rows: T[] }>;

const poolSqlQuery: SpamSqlQuery = <T extends QueryResultRow>(
  text: string,
  params?: unknown[],
) => pool.query<T>(text, params);

interface MsgRow {
  packet_hash: string;
  network: string;
  sender: string | null;
  message: string | null;
  channel_hash: string | null;
  summary: string | null;
  claimed_ts: string | null;
  encrypted_raw?: string | null;
  encrypted_pattern?: string | null;
  prior_key?: string | null;
  prior_last_seen?: Date | null;
  observed_at: Date;
}

interface ObsRow {
  packet_hash: string;
  observer_id: string;
  lat: number;
  lon: number;
  min_hop: number | null;
  best_rssi: number | null;
  best_snr: number | null;
}

/** Extract a coarse channel label ("Public", "test", …) from the _summary prefix. */
function channelLabel(summary: string | null, channelHash: string | null): string {
  if (summary) {
    const m = summary.match(/^\[([^\]]+)\]/);
    if (m && m[1]) return m[1];
  }
  return channelHash ? `ch:${channelHash}` : 'unknown';
}

/**
 * Load decoded messages and encrypted group patterns (one logical transmission per packet_hash)
 * within the analysis window, each with its geolocated observers.
 */
export type SpamAnalysisWindow = { start: Date; end: Date };

export async function countLogicalMessages(
  window: SpamAnalysisWindow,
  signal?: AbortSignal,
): Promise<number> {
  const result = await analyticsQuery<{ count: string }>(
    `SELECT COUNT(DISTINCT p.packet_hash)::text AS count
       FROM mesh.packets p
      WHERE p.packet_type = 5
        AND p.time >= $1
        AND p.time < $2
        AND p.network = ANY($3)
        AND (p.payload->'decrypted' ? 'message' OR (
          NOT (p.payload ? 'decrypted')
          AND p.payload->>'channelHash' ~ '^[0-9A-Fa-f]{2}$'
          AND p.payload->>'ciphertext' ~ '^([0-9A-Fa-f]{32}){2,15}$'
        ))
        AND ${publicPacketPrivacySql('p')}`,
    [window.start, window.end, NETWORKS],
    signal,
  );
  return Number(result.rows[0]?.count ?? 0);
}

export async function loadRecentMessages(
  cfg: SpamMessageConfig,
  fixedWindow?: SpamAnalysisWindow,
  signal?: AbortSignal,
  runQuery: SpamSqlQuery = analyticsQuery,
): Promise<MessageRecord[]> {
  const windowEnd = fixedWindow?.end ?? new Date();
  const windowStart = fixedWindow?.start
    ?? new Date(windowEnd.getTime() - cfg.analysisWindowHours * 60 * 60 * 1000);

  const msgRes = await runQuery<MsgRow>(
    `WITH logical_messages AS (
       SELECT DISTINCT ON (p.packet_hash)
          p.packet_hash,
          p.network,
          p.payload->'decrypted'->>'sender'    AS sender,
          p.payload->'decrypted'->>'message'   AS message,
          upper(p.payload->>'channelHash')     AS channel_hash,
          CASE WHEN p.payload ? 'decrypted' THEN p.payload->>'_summary' END AS summary,
          CASE WHEN NOT (p.payload ? 'decrypted') THEN p.raw_hex END AS encrypted_raw,
          CASE WHEN NOT (p.payload ? 'decrypted')
               THEN md5(lower(substr(p.payload->>'ciphertext', 33))) END AS encrypted_pattern,
          p.payload->'decrypted'->>'timestamp' AS claimed_ts,
          p.time                               AS observed_at
       FROM mesh.packets p
       WHERE p.packet_type = 5
         AND p.time >= $1
         AND p.time < $2
         AND p.network = ANY($3)
         AND ((p.payload->'decrypted' ? 'message') OR (
           NOT (p.payload ? 'decrypted')
           AND p.payload->>'channelHash' ~ '^[0-9A-Fa-f]{2}$'
           AND p.payload->>'ciphertext' ~ '^([0-9A-Fa-f]{32}){2,15}$'
         ))
         AND COALESCE(p.payload->'decrypted'->>'sender', '') NOT LIKE '%🚫%'
         AND ${publicPacketPrivacySql('p')}
       ORDER BY p.packet_hash, p.time ASC
     ),
     signature_keys AS (
       SELECT logical_messages.*,
              CASE WHEN encrypted_pattern IS NULL THEN MD5(LOWER(BTRIM(COALESCE(message, ''))))
                   ELSE channel_hash || ':' || encrypted_pattern END AS signature,
              LOWER(BTRIM(COALESCE(sender, ''))) AS normalized_sender
         FROM logical_messages
     ),
     signature_stats AS (
       SELECT network,
              signature,
              COUNT(*) AS signature_count,
              COUNT(DISTINCT normalized_sender) AS distinct_sender_count
         FROM signature_keys
        GROUP BY network, signature
     ),
     -- Reconstruct signatures only from eligible packets still inside the
     -- analysis window. Stored channel bytes alone cannot identify a campaign.
     known_patterns AS (
       SELECT DISTINCT ON (k.network, k.signature)
              k.network, k.signature, i.incident_key AS prior_key,
              i.first_seen AS prior_first_seen, i.last_seen AS prior_last_seen
         FROM signature_keys k
         JOIN analytics.spam_message_members m
           ON m.network = k.network AND m.packet_hash = k.packet_hash
          AND m.channel_hash = k.channel_hash
         JOIN analytics.spam_message_incidents i ON i.incident_key = m.incident_key
        WHERE k.encrypted_pattern IS NOT NULL
          AND (m.channel_label = $7 OR (i.canonical_text = '' AND cardinality(i.sender_names) = 0))
          AND m.observed_at >= $1 AND m.observed_at < $2
          AND i.visibility_generation = (SELECT generation FROM ops.public_visibility_state WHERE singleton)
        ORDER BY k.network, k.signature, i.last_seen DESC, i.incident_key
     ),
     signature_ranked AS (
       SELECT signature_keys.*,
              signature_stats.signature_count,
              signature_stats.distinct_sender_count, known_patterns.prior_key, known_patterns.prior_last_seen
         FROM signature_keys
         JOIN signature_stats USING (network, signature)
         LEFT JOIN known_patterns
           ON known_patterns.network = signature_keys.network
          AND known_patterns.signature = signature_keys.signature
          AND signature_keys.observed_at >= known_patterns.prior_first_seen
     )
     SELECT packet_hash, network, sender, message, channel_hash, summary, claimed_ts, observed_at, encrypted_pattern, encrypted_raw, prior_key, prior_last_seen
       FROM (
         SELECT *, ROW_NUMBER() OVER (PARTITION BY encrypted_pattern IS NULL ORDER BY observed_at DESC, packet_hash) AS lane_rank
           FROM signature_ranked
          WHERE encrypted_pattern IS NULL OR signature_count >= 3 OR prior_key IS NOT NULL
       ) candidates
      WHERE encrypted_pattern IS NULL OR lane_rank <= $6
      ORDER BY (
                 signature_count >= $4
                 AND distinct_sender_count <= $5
               ) DESC,
               (encrypted_pattern IS NOT NULL) DESC,
               signature_count DESC,
               observed_at DESC,
               packet_hash
      LIMIT $8`,
    [
      windowStart,
      windowEnd,
      NETWORKS,
      cfg.minTransmissions,
      cfg.maxIndependentSenders,
      Math.floor(Math.min(cfg.maxMessagesPerRun, cfg.maxCandidatePacketRows) / 4),
      ENCRYPTED_CHANNEL,
      cfg.maxCandidatePacketRows + 1,
    ],
    signal,
  );

  if (msgRes.rows.length === 0) return [];

  // One lookahead row distinguishes a full page from actual truncation without
  // materializing an unbounded corpus. The omitted count is a lower bound.
  reportSpamAnalysisTruncation('candidates', msgRes.rows.length, cfg.maxCandidatePacketRows);
  const candidateRows = msgRes.rows.slice(0, cfg.maxCandidatePacketRows);
  reportSpamAnalysisTruncation('messages', candidateRows.length, cfg.maxMessagesPerRun);
  const selectedRows = candidateRows.slice(0, cfg.maxMessagesPerRun);
  const hashes = selectedRows.map((r) => r.packet_hash);
  const obsRes = await runQuery<ObsRow>(
    `WITH ranked_observers AS (
     SELECT p.packet_hash,
            p.rx_node_id        AS observer_id,
            n.lat, n.lon,
            MIN(p.hop_count)    AS min_hop,
            MAX(p.rssi)         AS best_rssi,
            MAX(p.snr)          AS best_snr
     FROM mesh.packets p
     JOIN core.nodes n ON n.node_id = p.rx_node_id
     WHERE p.packet_type = 5
       AND p.time >= $1
       AND p.time < $2
       AND p.network = ANY($3)
       AND ${publicPacketPrivacySql('p')}
       AND p.rx_node_id IS NOT NULL
       AND (n.name IS NULL OR n.name NOT LIKE '%🚫%')
       AND n.lat IS NOT NULL AND n.lon IS NOT NULL
       AND p.packet_hash = ANY($4)
     GROUP BY p.packet_hash, p.rx_node_id, n.lat, n.lon
     )
     SELECT packet_hash, observer_id, lat, lon, min_hop, best_rssi, best_snr
       FROM (
         SELECT ranked_observers.*,
                ROW_NUMBER() OVER (
                  PARTITION BY packet_hash
                  ORDER BY best_snr DESC NULLS LAST, observer_id
                ) AS observer_rank
           FROM ranked_observers
       ) bounded_observers
      WHERE observer_rank <= $5`,
    [windowStart, windowEnd, NETWORKS, hashes, cfg.maxObserversPerMessage],
    signal,
  );

  const obsByHash = new Map<string, ObserverObservation[]>();
  for (const o of obsRes.rows) {
    const arr = obsByHash.get(o.packet_hash) ?? [];
    arr.push({
      observerId: o.observer_id,
      lat: Number(o.lat),
      lon: Number(o.lon),
      hopCount: o.min_hop == null ? null : Number(o.min_hop),
      rssi: o.best_rssi == null ? null : Number(o.best_rssi),
      snr: o.best_snr == null ? null : Number(o.best_snr),
    });
    obsByHash.set(o.packet_hash, arr);
  }

  const records: MessageRecord[] = [];
  for (const r of selectedRows) {
    const publicMatch = r.encrypted_pattern && r.encrypted_raw && r.channel_hash
      ? checkPublicChannel(r.encrypted_raw, r.channel_hash) : undefined;
    if (publicMatch === 'excluded' || (publicMatch && cfg.excludeChannels.includes(publicMatch.channel.replace(/^#/, '').toLowerCase()))) continue;
    const text = r.encrypted_pattern ? '' : (r.message ?? '').slice(0, cfg.maxNormalizedChars);
    if (!r.encrypted_pattern && text.trim().length === 0) continue;
    const claimed = r.claimed_ts != null && /^\d+$/.test(r.claimed_ts) ? Number(r.claimed_ts) : undefined;
    records.push({
      id: r.packet_hash,
      network: r.network,
      sender: r.encrypted_pattern ? '' : r.sender ?? 'unknown',
      publicMatch,
      encryptedPattern: r.encrypted_pattern ?? undefined,
      priorCampaign: r.prior_key && r.prior_last_seen
        ? { key: r.prior_key, lastSeen: r.prior_last_seen.getTime() } : undefined,
      text,
      norm: normalizeMessage(text),
      channelHash: r.channel_hash ?? '',
      channelLabel: r.encrypted_pattern ? ENCRYPTED_CHANNEL : channelLabel(r.summary, r.channel_hash),
      observedAt: r.observed_at.getTime(),
      claimedTs: claimed,
      observers: obsByHash.get(r.packet_hash) ?? [],
    });
  }
  return records;
}

export interface PersistResult {
  upserted: number;
  removed: number;
  active: number;
  lifecycleExpired: number;
}

export interface PersistableIncident {
  incident: Incident;
  origin: OriginEstimate;
  status: IncidentStatus;
  publicJson: PublicIncident;
}

export async function withSpamAnalyzerLease<T>(task: () => Promise<T>): Promise<T | null> {
  const client = await pool.connect();
  const leaseKey = 'ukmesh-spam-message-analyzer-v2';
  try {
    const acquired = await client.query<{ acquired: boolean }>(
      'SELECT pg_try_advisory_lock(hashtext($1)) AS acquired',
      [leaseKey],
    );
    if (!acquired.rows[0]?.acquired) return null;
    try {
      return await task();
    } finally {
      await client.query('SELECT pg_advisory_unlock(hashtext($1))', [leaseKey]);
    }
  } finally {
    client.release();
  }
}

export function selectIncidentEvidenceMembers(
  members: MessageRecord[],
  limit: number,
  representativeText: string,
): MessageRecord[] {
  const boundedLimit = Math.max(1, Math.floor(limit));
  if (members.length <= boundedLimit) return [...members].sort((a, b) => a.observedAt - b.observedAt);
  const chronological = [...members].sort((a, b) => a.observedAt - b.observedAt);
  const selected = new Map<string, MessageRecord>();
  const add = (member: MessageRecord | undefined) => {
    if (member && selected.size < boundedLimit) selected.set(member.id, member);
  };
  // Small budgets cannot retain every anchor. Prioritize current activity,
  // then the historical endpoint, then a representative message.
  add(chronological.at(-1));
  add(chronological[0]);
  add(chronological.find((member) => member.text === representativeText));
  const newestBudget = Math.max(1, Math.floor(boundedLimit / 2));
  for (const member of chronological.slice(-newestBudget)) add(member);
  const remaining = boundedLimit - selected.size;
  if (remaining > 0) {
    const stride = Math.max(1, Math.floor(chronological.length / remaining));
    for (let index = 0; index < chronological.length && selected.size < boundedLimit; index += stride) {
      add(chronological[index]);
    }
  }
  for (let index = chronological.length - 1; index >= 0 && selected.size < boundedLimit; index -= 1) {
    add(chronological[index]);
  }
  return [...selected.values()].sort((a, b) => a.observedAt - b.observedAt);
}

/**
 * Publish one already-merged campaign per key. Preserve historical first_seen
 * in both the row and public JSON, and never let an older bounded snapshot
 * replace newer activity/evidence. Missing campaigns are not absence evidence.
 */
export async function persistIncidents(
  items: PersistableIncident[],
  cfg: SpamMessageConfig,
  analysisRun: AnalysisPublicationHandle,
): Promise<PersistResult> {
  if (new Set(items.map((item) => item.incident.key)).size !== items.length) {
    throw new Error('SPAM_DUPLICATE_INCIDENT_KEYS: merge qualifying bursts before publication');
  }
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query(`SET LOCAL statement_timeout = '${Math.trunc(cfg.dbStatementTimeoutMs)}ms'`);
    await assertAnalysisPublicationLease(client, analysisRun);

    let active = 0;
    let upserted = 0;

    for (const { incident, origin, status, publicJson } of items) {
      const published = await client.query(
        `INSERT INTO analytics.spam_message_incidents
           (incident_key, network, status, first_seen, last_seen, message_count, observer_count,
            channels, username_variants, sender_names, representative_text, canonical_text,
            spam_marker, score, reasons, origin_lat, origin_lon, origin_radius_km, origin_region,
            origin_confidence, origin_level, public_json, visibility_generation, updated_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,NOW())
         ON CONFLICT (incident_key) DO UPDATE SET
           status            = EXCLUDED.status,
           first_seen        = LEAST(analytics.spam_message_incidents.first_seen, EXCLUDED.first_seen),
           last_seen         = GREATEST(analytics.spam_message_incidents.last_seen, EXCLUDED.last_seen),
           message_count     = EXCLUDED.message_count,
           observer_count    = EXCLUDED.observer_count,
           channels          = EXCLUDED.channels,
           username_variants = EXCLUDED.username_variants,
           sender_names      = EXCLUDED.sender_names,
           representative_text = EXCLUDED.representative_text,
           canonical_text    = EXCLUDED.canonical_text,
           spam_marker       = EXCLUDED.spam_marker,
           score             = EXCLUDED.score,
           reasons           = EXCLUDED.reasons,
           origin_lat        = EXCLUDED.origin_lat,
           origin_lon        = EXCLUDED.origin_lon,
           origin_radius_km  = EXCLUDED.origin_radius_km,
           origin_region     = EXCLUDED.origin_region,
           origin_confidence = EXCLUDED.origin_confidence,
           origin_level      = EXCLUDED.origin_level,
           public_json       = jsonb_set(EXCLUDED.public_json, '{firstSeen}',
                                 to_jsonb(LEAST(analytics.spam_message_incidents.first_seen, EXCLUDED.first_seen)), true),
           visibility_generation = EXCLUDED.visibility_generation,
           updated_at        = NOW()
         WHERE EXCLUDED.last_seen >= analytics.spam_message_incidents.last_seen
         RETURNING incident_key`,
        [
          incident.key,
          incident.network,
          status,
          new Date(incident.firstSeen),
          new Date(incident.lastSeen),
          incident.messageCount,
          incident.observerCount,
          incident.channels,
          publicJson.usernameVariants,
          incident.senderNames,
          incident.representativeText,
          incident.canonicalText,
          incident.hasSpamMarker,
          incident.score,
          JSON.stringify(incident.reasons),
          origin.lat,
          origin.lon,
          origin.radiusKm,
          origin.region,
          origin.confidence,
          origin.level,
          JSON.stringify(publicJson),
          analysisRun.privacyGeneration ?? null,
        ],
      );

      if (published.rows.length === 0) continue;
      upserted += 1;
      if (status === 'active') active += 1;

      // Replace members for this incident.
      await client.query('DELETE FROM analytics.spam_message_members WHERE incident_key = $1', [incident.key]);
      const evidenceMembers = selectIncidentEvidenceMembers(
        incident.members,
        cfg.maxEvidenceMembersPerIncident,
        incident.representativeText,
      );
      for (const m of evidenceMembers) {
        const obs = m.observers;
        const minHop = obs.reduce<number | null>((acc, o) => {
          if (o.hopCount == null) return acc;
          return acc == null ? o.hopCount : Math.min(acc, o.hopCount);
        }, null);
        const bestRssi = obs.reduce<number | null>((acc, o) => {
          if (o.rssi == null) return acc;
          return acc == null ? o.rssi : Math.max(acc, o.rssi);
        }, null);
        const bestSnr = obs.reduce<number | null>((acc, o) => {
          if (o.snr == null) return acc;
          return acc == null ? o.snr : Math.max(acc, o.snr);
        }, null);
        await client.query(
          `INSERT INTO analytics.spam_message_members
             (incident_key, packet_hash, network, observed_at, sender, channel_label, channel_hash,
              observer_count, min_hop_count, best_rssi, best_snr)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
           ON CONFLICT (incident_key, packet_hash) DO NOTHING`,
          [
            incident.key,
            m.id,
            m.network,
            new Date(m.observedAt),
            m.sender,
            m.channelLabel,
            m.channelHash,
            new Set(obs.map((o) => o.observerId)).size,
            minHop,
            bestRssi,
            bestSnr,
          ],
        );
      }
    }

    // A bounded pass is not absence evidence. Lifecycle expiry is independent,
    // so never delete a prior incident merely because this page did not see it.
    const removed = 0;

    // Re-evaluate active/closed for ALL incidents based on age (covers ones that
    // aged out of the window this run and should now flip to closed).
    const lifecycle = await client.query(
      `UPDATE analytics.spam_message_incidents
         SET status = 'closed',
             public_json = jsonb_set(public_json, '{status}', '"closed"'::jsonb, true),
             updated_at = NOW()
       WHERE status = 'active'
         AND last_seen <= NOW() - ($1 * INTERVAL '1 millisecond')`,
      [cfg.ongoingWindowMs],
    );

    await assertAnalysisPublicationLease(client, analysisRun);
    await client.query('COMMIT');
    return {
      upserted,
      removed,
      active,
      lifecycleExpired: lifecycle.rowCount ?? 0,
    };
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

// ---------------------------------------------------------------------------
// Public reads
// ---------------------------------------------------------------------------

export interface IncidentListOptions {
  status?: IncidentStatus;
  minConfidence?: number;
  limit?: number;
  offset?: number;
}

// Constrain Timescale chunk selection to the original observation. JS Date
// truncates fractional milliseconds, so match the whole stored millisecond.
// OFFSET 0 keeps this correlated lookup from becoming a hash join over
// the entire retained packet history when there are very few incidents.
const visibleMemberSql = `EXISTS (
  SELECT 1 FROM mesh.packets p
   WHERE p.packet_hash = m.packet_hash AND p.network = m.network
     AND p.packet_type = 5 AND p.time >= m.observed_at
     AND p.time < m.observed_at + INTERVAL '1 millisecond'
     AND ${publicPacketPrivacySql('p')}
   OFFSET 0
)`;

export async function getPublicIncidents(
  options: IncidentListOptions = {},
  runQuery: SpamSqlQuery = poolSqlQuery,
): Promise<PublicIncident[]> {
  const params: unknown[] = [];
  const where: string[] = ['i.visibility_generation = (SELECT generation FROM ops.public_visibility_state WHERE singleton = TRUE)'];
  if (options.status) {
    params.push(options.status);
    where.push(`i.status = $${params.length}`);
  }
  if (options.minConfidence != null) {
    params.push(options.minConfidence);
    where.push(`i.score >= $${params.length}`);
  }
  // Incidents persist a prepared public_json, so their member packets must be
  // re-checked against the canonical privacy predicate at read time: a node can
  // be marked private after the incident was written.
  where.push(`EXISTS (
         SELECT 1
           FROM analytics.spam_message_members m
           WHERE m.incident_key = i.incident_key AND ${visibleMemberSql}
       )`);
  const limit = Math.max(1, Math.min(200, Math.floor(options.limit ?? 100)));
  const offset = Math.max(0, Math.floor(options.offset ?? 0));
  params.push(limit, offset);
  const res = await runQuery<{ public_json: PublicIncident }>(
    `SELECT i.public_json
     FROM analytics.spam_message_incidents i
     WHERE ${where.join(' AND ')}
     ORDER BY (i.status = 'active') DESC, i.last_seen DESC
     LIMIT $${params.length - 1} OFFSET $${params.length}`,
    params,
  );
  return res.rows.map((r) => r.public_json);
}

export interface PublicStatus {
  ongoing: boolean;
  activeIncidents: number;
  totalIncidents: number;
  messagesLast24h: number;
  observersInvolved: number;
  lastIncidentAt: string | null;
  updatedAt: string;
}

export async function getPublicStatus(minConfidence = 0): Promise<PublicStatus> {
  const res = await pool.query<{
    active: string;
    total: string;
    last_incident: Date | null;
    msgs_24h: string;
    observers_24h: string;
  }>(
    `SELECT
        COUNT(*) FILTER (WHERE status = 'active')                         AS active,
        COUNT(*)                                                          AS total,
        MAX(last_seen)                                                    AS last_incident,
        COALESCE(SUM(message_count) FILTER (WHERE last_seen > NOW() - INTERVAL '24 hours'), 0)  AS msgs_24h,
        COALESCE(SUM(observer_count) FILTER (WHERE status = 'active'), 0) AS observers_24h
     FROM analytics.spam_message_incidents
     WHERE score >= $1
       AND visibility_generation = (SELECT generation FROM ops.public_visibility_state WHERE singleton = TRUE)`,
    [minConfidence],
  );
  const row = res.rows[0]!;
  const active = Number(row.active ?? 0);
  return {
    ongoing: active > 0,
    activeIncidents: active,
    totalIncidents: Number(row.total ?? 0),
    messagesLast24h: Number(row.msgs_24h ?? 0),
    observersInvolved: Number(row.observers_24h ?? 0),
    lastIncidentAt: row.last_incident ? row.last_incident.toISOString() : null,
    updatedAt: new Date().toISOString(),
  };
}

export interface PublicTimelineEntry {
  observedAt: string;
  channel: string;
  observerCount: number;
  minHopCount: number | null;
  bestRssi: number | null;
  bestSnr: number | null;
}

export async function getPublicIncident(
  key: string,
  runQuery: SpamSqlQuery = poolSqlQuery,
): Promise<(PublicIncident & { timeline: PublicTimelineEntry[] }) | null> {
  const res = await runQuery<{ public_json: PublicIncident }>(
    `SELECT i.public_json
       FROM analytics.spam_message_incidents i
      WHERE i.incident_key = $1
        AND i.visibility_generation = (SELECT generation FROM ops.public_visibility_state WHERE singleton = TRUE)
        AND EXISTS (
              SELECT 1
                FROM analytics.spam_message_members m
                WHERE m.incident_key = i.incident_key AND ${visibleMemberSql}
            )`,
    [key],
  );
  if (res.rows.length === 0) return null;
  const incident = res.rows[0]!.public_json;

  const members = await runQuery<{
    observed_at: Date;
    channel_label: string | null;
    observer_count: number;
    min_hop_count: number | null;
    best_rssi: number | null;
    best_snr: number | null;
  }>(
    `SELECT m.observed_at, m.channel_label, m.observer_count,
            m.min_hop_count, m.best_rssi, m.best_snr
     FROM analytics.spam_message_members m
     WHERE m.incident_key = $1
       AND ${visibleMemberSql}
     ORDER BY m.observed_at ASC
     LIMIT 500`,
    [key],
  );

  const timeline: PublicTimelineEntry[] = members.rows.map((m) => ({
    observedAt: m.observed_at.toISOString(),
    channel: m.channel_label ?? 'unknown',
    observerCount: Number(m.observer_count ?? 0),
    minHopCount: m.min_hop_count == null ? null : Number(m.min_hop_count),
    bestRssi: m.best_rssi == null ? null : Number(m.best_rssi),
    bestSnr: m.best_snr == null ? null : Number(m.best_snr),
  }));

  return { ...incident, timeline };
}
