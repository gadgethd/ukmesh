import type { DatabaseQueryFn } from '../db/contracts.js';
import { observedPath } from '../queue/observedPath.js';
import { query } from '../db/runtime.js';
import { decodePacketCompat } from '../mqtt/decodePacket.js';
import { buildChannelEntries, buildCombinedKeyStore } from '../mqtt/channelRegistry.js';

export async function backfillHistoricalLinks(
  queueFn: (
    packetHash: string,
    rxNodeId: string,
    srcNodeId: string | undefined,
    path: string[],
    hopCount: number | undefined,
    pathHashSizeBytes: number | undefined,
    routeType: number,
  ) => void | Promise<unknown>,
  options: { windowEnd?: Date; batchSize?: number; query?: DatabaseQueryFn } = {},
): Promise<void> {
  const keyStore = buildCombinedKeyStore(buildChannelEntries(process.env['MESHCORE_CHANNEL_SECRETS']));
  const windowEnd = options.windowEnd ?? new Date();
  const batchSize = Math.min(10_000, Math.max(100, Math.floor(options.batchSize ?? 2_000)));
  const read: DatabaseQueryFn = options.query ?? query;
  let packet = '', receiver = '';
  let queued = 0;
  while (true) {
    // Queue identity is (packet, receiver). A flood can reach several receivers
    // by different paths. Within one identity, ignore empty receptions and
    // refuse conflicting paths rather than selecting the latest arbitrarily.
    const res = await read<{
      packet_hash: string; rx_node_id: string; src_node_id: string | null; raw_hex: string;
      route_type: number; path_hashes: string[]; path_hash_size_bytes: number;
    }>(
      `SELECT packet_hash, rx_node_id, min(src_node_id) AS src_node_id,
              min(raw_hex) AS raw_hex, min(route_type) AS route_type,
              min(path_hashes) AS path_hashes, min(path_hash_size_bytes) AS path_hash_size_bytes
       FROM mesh.packets
       WHERE time < $1
         AND (packet_hash, rx_node_id) > ($2, $3)
         AND packet_hash <> '' AND rx_node_id <> ''
         AND route_type IN (0, 1)
         AND path_hash_size_bytes IN (2, 3)
         AND hop_count = cardinality(path_hashes)
         AND hop_count BETWEEN 1 AND 64 / NULLIF(path_hash_size_bytes, 0)
         AND raw_hex <> ''
       GROUP BY packet_hash, rx_node_id
       HAVING count(DISTINCT (src_node_id, route_type, path_hash_size_bytes, path_hashes)) = 1
       ORDER BY packet_hash, rx_node_id
       LIMIT $4`,
      [windowEnd, packet, receiver, batchSize],
    );
    if (res.rows.length === 0) break;
    for (const row of res.rows) {
      let compat: ReturnType<typeof decodePacketCompat>;
      try {
        compat = decodePacketCompat(row.raw_hex, keyStore);
      } catch {
        continue;
      }
      if (compat.metadataValid && compat.routeType === row.route_type
        && compat.pathHashSize === row.path_hash_size_bytes && compat.pathHashes
        && observedPath(row.route_type, row.path_hashes, compat.pathHashCount, row.path_hash_size_bytes)
        && compat.pathHashes.every((hop, i) => hop === row.path_hashes[i].toUpperCase())) {
        // Admission failures are operational failures, not decode failures.
        // Let the privileged caller abort rather than publish a partial graph.
        await queueFn(
          row.packet_hash,
          row.rx_node_id,
          row.src_node_id ?? undefined,
          compat.pathHashes,
          compat.pathHashCount,
          compat.pathHashSize,
          compat.routeType,
        );
        queued++;
      }
    }
    const last = res.rows.at(-1)!;
    packet = last.packet_hash;
    receiver = last.rx_node_id;
    if (res.rows.length < batchSize) break;
  }
  console.log(`[app] historical link backfill: queued ${queued} observations`);
}
