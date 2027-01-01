/**
 * Helpers for the ScotMesh Stream -> UKMesh bridge.
 *
 * The stream publishes mctomqtt-shaped JSON envelopes on
 * `meshcore/{IATA}/{OBSERVER_PUBLIC_KEY}/packets`. UKMesh ingests the same
 * topic shape from its own broker, so an accepted envelope can be republished
 * unchanged. These helpers validate the envelope before it reaches the UKMesh
 * broker and define the lookups the bridge uses to avoid re-sending an
 * observation UKMesh already holds from a direct observer.
 */

export const SCOTMESH_STREAM_PACKET_TOPIC = /^meshcore\/([A-Z0-9]{2,8})\/([0-9A-F]{64})\/packets$/;

const HEX_BYTES = /^(?:[0-9A-F]{2})+$/;

export type ScotmeshStreamEnvelope = {
  /** Topic exactly as received; the UKMesh ingest topic shape is identical. */
  topic: string;
  iata: string;
  observerKey: string;
  /** Upstream's short 32-bit display hash, when present. */
  hash: string | null;
  /** Raw MeshCore packet bytes (hex), used for the duplicate-observation check. */
  rawHex: string;
  /** Original payload text, published unchanged. */
  payload: string;
};

export function parseScotmeshStreamEnvelope(
  topic: string,
  payload: Buffer | string,
): ScotmeshStreamEnvelope | null {
  const match = SCOTMESH_STREAM_PACKET_TOPIC.exec(topic.trim());
  if (!match) return null;
  const iata = match[1]!;
  const observerKey = match[2]!;
  const text = (typeof payload === 'string' ? payload : payload.toString('utf8')).trim();
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null;
  const record = parsed as Record<string, unknown>;
  const raw = typeof record['raw'] === 'string' ? record['raw'].trim().toUpperCase() : '';
  if (!HEX_BYTES.test(raw)) return null;
  const originId = typeof record['origin_id'] === 'string'
    ? record['origin_id'].trim().toUpperCase()
    : null;
  if (originId !== null && originId !== observerKey) return null;
  const type = typeof record['type'] === 'string' ? record['type'].trim().toUpperCase() : null;
  if (type !== null && type !== 'PACKET') return null;
  const hash = typeof record['hash'] === 'string' && record['hash'].trim()
    ? record['hash'].trim().toUpperCase()
    : null;
  return { topic: topic.trim(), iata, observerKey, hash, rawHex: raw, payload: text };
}

/**
 * Active owner-linked UKMesh nodes have their own direct MQTT feed. The
 * stream relays some of those observers too, so their stream copies are
 * skipped instead of being ingested twice.
 */
export const OWNED_OBSERVERS_SQL =
  'SELECT node_id FROM core.owner_account_nodes WHERE revoked_at IS NULL';

/**
 * Matches an existing observation of the same observer and reception.
 * `raw_hex` carries the relay path as received, so a second reception over a
 * different path stays a distinct observation (as it does for direct ingest).
 */
export const RECENT_OBSERVATION_SQL = `SELECT 1 FROM mesh.packets
  WHERE rx_node_id = $1
    AND time > now() - ($2::int * interval '1 minute')
    AND raw_hex = $3
  LIMIT 1`;
