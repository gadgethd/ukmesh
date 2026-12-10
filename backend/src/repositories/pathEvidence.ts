import type { QueryResultRow } from 'pg';

export type QueryFn = <T extends QueryResultRow = QueryResultRow>(
  text: string,
  params?: unknown[],
) => Promise<{ rows: T[] }>;

export type HistoricPathNode = QueryResultRow & {
  node_id: string;
  name: string | null;
  lat: number;
  lon: number;
  iata: string | null;
  role: number | null;
  last_seen: string | Date;
  is_online: true;
  hardware_model: string | null;
  public_key: string | null;
  advert_count: number | null;
  elevation_m: number | null;
  network: string | null;
};

/**
 * Resolve trustworthy multibyte relay hashes against the historic inventory.
 * Only a unique, coordinate-bearing repeater can be reactivated; its stored
 * coordinates are returned unchanged for the live node upsert.
 */
export async function reactivateHistoricPathNodes(
  query: QueryFn,
  input: {
    pathHashes: string[];
    sizeBytes: number;
    seenAt: Date;
    routeType?: number;
    network?: string;
  },
): Promise<HistoricPathNode[]> {
  const { pathHashes, sizeBytes, seenAt, routeType, network } = input;
  // Direct routes contain a future route. Only Flood/TransportFlood paths are
  // evidence that the listed relay actually handled this packet.
  if ((routeType !== 0 && routeType !== 1) || (sizeBytes !== 2 && sizeBytes !== 3)) return [];

  return reactivateHistoricPathNodeBatch(query, {
    hints: new Map(pathHashes.map(hash => [hash, seenAt.getTime()])),
    sizeBytes, network,
  });
}

export function normalizeHistoricPathPrefix(rawHash: string, sizeBytes: 2 | 3): string | undefined {
  const hash = String(rawHash).trim().toUpperCase();
  return hash.length === sizeBytes * 2 && /^[0-9A-F]+$/.test(hash) ? hash : undefined;
}

/** Apply the latest observation for each relay prefix from a committed batch. */
export async function reactivateHistoricPathNodeBatch(
  query: QueryFn,
  { hints, sizeBytes, network }: { hints: ReadonlyMap<string, number>; sizeBytes: 2 | 3; network?: string },
): Promise<HistoricPathNode[]> {
  const prefixLength = sizeBytes * 2;
  const latest = new Map<string, number>();
  for (const [rawHash, seenAt] of hints) {
    const hash = normalizeHistoricPathPrefix(rawHash, sizeBytes);
    if (!hash) continue;
    latest.set(hash, Math.max(latest.get(hash) ?? seenAt, seenAt));
  }
  if (latest.size === 0) return [];

  const networkScope = network === 'test'
    ? "n.network = 'test'"
    : "n.network IS DISTINCT FROM 'test'";
  // prefixLength is restricted above to 4 or 6, allowing the matching
  // functional indexes to be used without interpolating caller input.
  const result = await query<HistoricPathNode>(
    `WITH input AS (
       SELECT hash, seen_at FROM unnest($1::text[], $2::timestamptz[]) AS hints(hash, seen_at)
     ),
     matched AS (
       SELECT hit.node_id, i.seen_at
       FROM input i
       CROSS JOIN LATERAL (
         SELECT MIN(relay.node_id) AS node_id
         FROM (
           SELECT n.node_id
           FROM core.nodes n
           WHERE UPPER(LEFT(n.node_id, ${prefixLength})) = i.hash
             AND (n.role = 2 OR n.role IS NULL)
             AND ${networkScope}
             AND n.lat BETWEEN -90 AND 90
             AND n.lon BETWEEN -180 AND 180
             AND NOT (ABS(n.lat) < 1e-9 AND ABS(n.lon) < 1e-9)
           -- A second eligible relay makes the prefix ambiguous.
           LIMIT 2
         ) relay
         HAVING COUNT(*) = 1
       ) hit
     ),
     -- This live-map hint is best-effort. A busy relay is retried by later
     -- traffic; waiting here can deadlock with the authoritative ingest writer.
     locked AS MATERIALIZED (
       SELECT n.node_id, m.seen_at
       FROM core.nodes n
       JOIN matched m ON m.node_id = n.node_id
       WHERE n.last_path_evidence_at IS NULL
          OR n.last_path_evidence_at < m.seen_at
       ORDER BY n.node_id
       FOR UPDATE OF n SKIP LOCKED
     ),
     updated AS (
       UPDATE core.nodes n
       SET last_path_evidence_at = locked.seen_at
       FROM locked
       WHERE n.node_id = locked.node_id
       RETURNING
         n.node_id,
         n.name,
         n.lat,
         n.lon,
         COALESCE(n.observer_iata, n.iata) AS iata,
         n.role,
         n.last_path_evidence_at AS last_seen,
         TRUE AS is_online,
         n.hardware_model,
         n.public_key,
         n.advert_count,
         n.elevation_m,
         n.network
     )
     SELECT * FROM updated ORDER BY node_id`,
    [[...latest.keys()], Array.from(latest.values(), time => new Date(time).toISOString())],
  );
  return result.rows;
}
