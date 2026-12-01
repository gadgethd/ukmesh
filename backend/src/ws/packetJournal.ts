import type { DatabaseQueryFn } from '../db/contracts.js';
import { publicLiveOutcomesTotal } from '../metrics/websocket.js';
import type { LivePacket, WSMessage } from '../types/index.js';
import type { PrivatePrefixCache } from '../privacy/privatePrefixCache.js';
import { PublicWsPrivacyIndex, authorizePublicWsMessage } from './privacy.js';

const PAGE_SIZE = 32;
const POLL_MS = 200;
const MAX_GROUPS_PER_TURN = 8;

export function validPacketCursor(value: string): boolean {
  return /^(0|[1-9][0-9]{0,18})$/.test(value) && BigInt(value) <= 9223372036854775807n;
}

export async function packetCursorBounds(query: DatabaseQueryFn) {
  const { rows: [row] } = await query<{ head: string; floor: string }>(`
    SELECT GREATEST(COALESCE((SELECT max(seq) FROM mesh.ingest_observation_ledger),0), floor)::text AS head,
           floor::text FROM mesh.socket_packet_retention WHERE singleton
  `, [], AbortSignal.timeout(5000));
  if (!row) throw new Error('PACKET_CURSOR_UNAVAILABLE');
  return row;
}

type Reader = {
  cursor: string;
  send: (messages: WSMessage[]) => boolean;
  reset: () => void;
};

/** One bounded page per distinct cursor. Failed reads or unavailable authority
 * leave every cursor in place. No private payload is retained between reads. */
export function createPacketJournal(
  query: DatabaseQueryFn,
  loadPolicy: () => Promise<PrivatePrefixCache | null>,
  loadParticipants: () => Promise<Array<{ node_id: string; name: string | null }>>,
) {
  const participants = new PublicWsPrivacyIndex();
  const outcome = (result: string, count = 1) => publicLiveOutcomesTotal.inc({ phase: 'packet_journal', outcome: result }, count);
  let participantGeneration = -1;
  let refreshAt = 0;
  const readers = new Set<Reader>();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let active: Promise<void> | undefined;
  let closed = false;

  function schedule(ms: number) {
    if (closed || active || timer || !readers.size) return;
    timer = setTimeout(() => {
      timer = undefined;
      active = poll().then(more => more ? 0 : POLL_MS, () => { outcome('read_retry'); return POLL_MS; }).then(next => {
        active = undefined;
        schedule(next);
      });
    }, ms).unref();
  }

  async function poll(): Promise<boolean> {
    const groups = new Map<string, Reader[]>();
    for (const reader of readers) {
      const group = groups.get(reader.cursor);
      if (group) group.push(reader);
      else if (groups.size < MAX_GROUPS_PER_TURN) groups.set(reader.cursor, [reader]);
    }
    let more = false;
    for (const [cursor, group] of groups) {
      // Rotate serviced readers so a recovering client cannot starve the live tail.
      for (const reader of group) if (readers.delete(reader)) readers.add(reader);
      const { rows } = await query<{ cursor: string; expired: boolean; packet: LivePacket | null }>(`
        WITH page AS MATERIALIZED (
          SELECT seq, observation_id, observed_at, socket_event_id, socket_event_ms
            FROM mesh.ingest_observation_ledger WHERE seq > $1::bigint ORDER BY seq LIMIT $2
        ), events AS (
        SELECT l.seq AS position, l.socket_event_id IS NOT NULL AND p.observation_id IS NULL AS expired,
               CASE WHEN p.visibility_ok AND NOT p.is_private THEN
          jsonb_strip_nulls(jsonb_build_object(
            'id', l.socket_event_id, 'ts', l.socket_event_ms, 'packetHash', p.packet_hash,
            'rxNodeId', p.rx_node_id, 'srcNodeId', p.src_node_id, 'topic', p.topic,
            'iata', p.iata, 'network', p.network, 'packetType', p.packet_type,
            'routeType', p.route_type, 'hopCount', p.hop_count, 'pathHashSizeBytes', p.path_hash_size_bytes,
            'direction', p.payload->>'direction', 'summary', p.payload->>'_summary', 'path', p.path_hashes,
            'advertCount', p.advert_count, 'transportCodes', p.transport_codes, 'regionScope', p.region_scope
          )) || CASE WHEN p.payload IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('payload', p.payload - '_summary') END
          END AS packet
          FROM page l LEFT JOIN LATERAL (
            SELECT p.* FROM mesh.packets p
             WHERE l.socket_event_id IS NOT NULL AND p.time = l.observed_at AND p.observation_id = l.observation_id
             LIMIT 1
          ) p ON TRUE
        UNION ALL
        SELECT floor, TRUE, NULL FROM mesh.socket_packet_retention WHERE singleton AND floor > $1::bigint
        ) SELECT position::text AS cursor, expired, packet FROM events ORDER BY position
      `, [cursor, PAGE_SIZE], AbortSignal.timeout(5000));
      if (!rows.length || closed) continue;
      if (rows.some(row => row.expired)) {
        for (const reader of group) if (readers.delete(reader)) reader.reset();
        continue;
      }
      let policy = await loadPolicy();
      if (policy && rows.some(row => row.packet) &&
          (policy.currentGeneration !== participantGeneration || Date.now() >= refreshAt)) {
        const generation = policy.currentGeneration;
        const nodes = await loadParticipants();
        policy = await loadPolicy();
        if (policy?.currentGeneration !== generation) continue;
        participants.replace(nodes);
        participantGeneration = generation;
        refreshAt = Date.now() + 300_000;
      }
      if (!policy || closed) {
        if (!closed) outcome('policy_retry');
        continue;
      }
      const messages: WSMessage[] = [];
      for (const row of rows) {
        if (!row.packet) continue;
        const packet = { ...row.packet, visibilityOk: true, isPrivate: false };
        if (participants.packetHasPrivateParticipant(packet)) continue;
        const message = authorizePublicWsMessage({
          type: 'packet', cursor: row.cursor, data: packet, ts: packet.ts,
        }, policy);
        if (message) messages.push(message);
      }
      for (const reader of group) {
        if (!readers.has(reader)) continue;
        try {
          if (!reader.send(messages)) { outcome('backpressure'); continue; }
          reader.cursor = rows[rows.length - 1]!.cursor;
          if (rows.length === PAGE_SIZE) more = true;
        } catch {
          outcome('write_retry');
          // The client retains its own processed cursor across transport failure.
        }
      }
    }
    return more;
  }

  return {
    add(cursor: string, send: Reader['send'], reset: Reader['reset']) {
      const reader = { cursor, send, reset };
      readers.add(reader);
      schedule(0);
      return () => { readers.delete(reader); };
    },
    async close() {
      closed = true;
      clearTimeout(timer);
      readers.clear();
      await active;
    },
  };
}
