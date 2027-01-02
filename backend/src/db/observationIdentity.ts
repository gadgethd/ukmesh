import { createHash, randomUUID } from 'node:crypto';

/** Stable across a restart for an undecodable, hashless MQTT envelope. */
export function fallbackPacketIdentity(payload: Buffer): string {
  return createHash('sha256').update('ukmesh:undecodable-envelope:v1\0').update(payload).digest('hex').toUpperCase();
}

export function ramMqttDeliveryKey(input: {
  clientId: string; messageId?: number; qos: number; topic: string;
  payload: Buffer; observationKey: string;
}): string {
  // QoS 0 has no packet identifier or broker redelivery contract. Give each
  // delivered envelope its own admission claim; RF dedupe remains independent.
  if (input.qos === 0) return `q0:${randomUUID()}`;
  if (input.qos !== 1 || !Number.isInteger(input.messageId)
    || input.messageId! < 1 || input.messageId! > 65_535) {
    throw new Error('MQTT_RAM_DELIVERY_ID_MISSING');
  }
  return createHash('sha256').update(JSON.stringify([
    input.clientId, input.messageId, input.topic, input.payload.toString('hex'), input.observationKey,
  ])).digest('hex');
}

/** Fields that distinguish one observer's RF sighting from another. */
export type ObservationIdentity = {
  packetHash: string;
  rxNodeId: string | null;
  topic: string;
  network: string;
  hopCount: number | null;
  routeType: number | null;
  pathHashes: string[] | null;
  pathHashSizeBytes: number | null;
  direction: 'rx' | 'tx' | null;
  receptionId?: string;
  radio?: { rawHex: string; rssi: number | null; snr: number | null };
};

/** A timestamped MQTT envelope names one reception across reconnects. The
 * broker retransmits the original bytes, including timestamp, path, receiver
 * and signal. This UUIDv8 is separate from the route-invariant wire UID.
 * The publisher clock is never used for partitioning or retention. */
export function timedReceptionId(topic: string, network: string, timestamp: unknown, rawPayload: Buffer): string | undefined {
  if (typeof timestamp !== 'string' && typeof timestamp !== 'number') return;
  if (typeof timestamp === 'string' && timestamp.length > 64) return;
  const value = typeof timestamp === 'number' || /^\d+(\.\d+)?$/.test(timestamp)
    ? Number(timestamp) : Date.parse(timestamp);
  if (!Number.isFinite(value) || value <= 0) return;
  const bytes = createHash('sha256').update('ukmesh:timed-reception:v1\0')
    .update(JSON.stringify([network, topic])).update('\0').update(rawPayload).digest();
  bytes[6] = (bytes[6]! & 0x0f) | 0x80;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const h = bytes.toString('hex', 0, 16);
  return `${h.slice(0,8)}-${h.slice(8,12)}-${h.slice(12,16)}-${h.slice(16,20)}-${h.slice(20)}`;
}

function normalizedPath(pathHashes: string[] | null): string[] | null {
  return pathHashes?.map((hash) => hash.trim().toUpperCase()) ?? null;
}

export function observationIdentityKey(observation: ObservationIdentity): string {
  if (observation.receptionId) return observation.receptionId;
  const { radio } = observation;
  return JSON.stringify([
    observation.packetHash,
    observation.rxNodeId,
    observation.topic,
    observation.network,
    observation.hopCount,
    observation.routeType,
    normalizedPath(observation.pathHashes),
    observation.pathHashSizeBytes,
    observation.direction,
    radio && createHash('sha256').update(radio.rawHex).digest('hex'),
    radio?.rssi,
    radio?.snr,
  ]);
}

/** The DUP probe must match the same sighting claimed by the live handler. */
export async function packetAlreadyPersisted(
  query: (sql: string, params: unknown[]) => Promise<{ rows: Array<{ present: boolean }> }>,
  observation: ObservationIdentity,
): Promise<boolean> {
  if (observation.receptionId) {
    const result = await query(
      'SELECT EXISTS (SELECT FROM mesh.ingest_observation_tombstones WHERE observation_id=$1::uuid) AS present',
      [observation.receptionId],
    );
    return Boolean(result.rows[0]?.present);
  }
  const result = await query(
    `SELECT EXISTS (
       SELECT 1 FROM mesh.packets_by_hash(ARRAY[$1::text]) AS packets
        WHERE rx_node_id IS NOT DISTINCT FROM $2::text
          AND topic = $3
          AND network = $4
          AND hop_count IS NOT DISTINCT FROM $5::int
          AND route_type IS NOT DISTINCT FROM $6::int
          AND path_hashes IS NOT DISTINCT FROM $7::text[]
          AND path_hash_size_bytes IS NOT DISTINCT FROM $8::int
          AND (payload->>'direction') IS NOT DISTINCT FROM $9::text
          AND ($10::text IS NULL OR (raw_hex = $10 AND rssi IS NOT DISTINCT FROM $11::float8
            AND snr IS NOT DISTINCT FROM $12::float8))
          AND time > NOW() - INTERVAL '30 days'
     ) AS present`,
    [
      observation.packetHash,
      observation.rxNodeId,
      observation.topic,
      observation.network,
      observation.hopCount,
      observation.routeType,
      normalizedPath(observation.pathHashes),
      observation.pathHashSizeBytes,
      observation.direction,
      observation.radio?.rawHex ?? null,
      observation.radio?.rssi ?? null,
      observation.radio?.snr ?? null,
    ],
  );
  return Boolean(result.rows[0]?.present);
}
