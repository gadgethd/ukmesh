/**
 * Rebuild the region-scope participation tables.
 *
 * For every distinct transport-flood (route 0) packet in the window:
 *   - decode the region via the candidate-name transport-code probe
 *   - collect relay path elements (union across ALL observation rows)
 *   - resolve elements to nodes (unique prefix match only; drop ambiguous)
 * Then tally node -> region -> distinct packets, plus unscoped relay evidence
 * (route 1, multibyte, 7d) for the green/red classification, and refresh:
 *   core.region_scope_stats, core.region_scope_members, core.repeater_scope_status,
 *   core.region_scope_run, core.region_scope_unattributed
 *
 * Membership floor: a node counts as a region member only when it relayed at
 * least MEMBER_MIN_SHARE_PCT (regions/memberShare.ts, currently 10%) of that
 * region's scoped packets. Token relays (the odd packet out of thousands) are
 * excluded from member lists, member counts and per-node region maps so the
 * region shapes and lists reflect each region's actual relay pattern.
 *
 * Run from backend/ (dist build):  node dist/tools/rebuildRegionParticipation.js
 * or via:  npm run regions:rebuild
 *
 * Env:
 *   MESHCORE_WORKER_DATABASE_URL  worker DSN (DATABASE_URL fallback)
 *   REGION_SCOPE_WINDOW_DAYS     scoped window in days (default 92, 7..365)
 *   MESHCORE_REGION_NAMES        extra probe names (comma-separated)
 *   MESHCORE_CHANNEL_SECRETS     extra channel secrets for the decoder keyStore
 *   REGION_SCOPE_DRY_RUN=1       compute + log but do not write
 *   REGION_SCOPE_ALLOW_EMPTY=1   publish a complete empty corpus (worker sets it)
 *   REGION_SCOPE_MAX_PACKETS     upper bound on distinct hashes per SQL unit (default 550000)
 *   REGION_SCOPE_MAX_NODES       node cap (default 100000)
 *   REGION_SCOPE_STATEMENT_TIMEOUT_MS SQL deadline (default 120000)
 *   REGION_SCOPE_WORK_MEM_KB     per-operation PostgreSQL scratch memory (default 16384)
 *   REGION_SCOPE_BITMAP_SCAN=auto   allow bitmap scans for bounded packet reads (0/1 override the full session)
 *
 * All five tables are refreshed wholesale inside ONE transaction (delete +
 * insert), so readers never observe an empty or partial state. If the scoped
 * corpus is non-empty but nothing decodes, the tool aborts without writing
 * (a broken probe list must never wipe good data).
 */

import pg from 'pg';
import { pathToFileURL } from 'node:url';
import { analyticsConnectionOptions } from '../platform/config/database.js';
import { regionRebuildSettings } from '../regions/rebuildSettings.js';
import { createRegionDecodeCache } from '../regions/decodeCache.js';
import { prepareScopedPacketSnapshot, readHeldScopedPackets, readScopedPackets, type ScopedPacketRow } from '../regions/scopedPackets.js';
import { readPublicResponseGeneration } from '../privacy/responseGeneration.js';
import { publicPacketPrivacySql } from '../platform/query/networkFilters.js';
import { UKMESH_NETWORK_SQL_LIST } from '../networks.js';
import { MeshCoreDecoder } from '@michaelhart/meshcore-decoder';
import { decodePacketCompat } from '../mqtt/decodePacket.js';
import { MEMBER_MIN_SHARE_PCT, meetsMemberShare } from '../regions/memberShare.js';
import { regionProbeNamesWithEnv } from '../regions/regionNames.js';
import { publicRegionProbe, transportCode0Of } from '../regions/scopeDecode.js';
import { createUnattributedClusterer, type LocatedNode } from '../regions/unattributed.js';
import { isPrivateNode } from '../privacy/privateNode.js';
import { withHeavyWorkAdmission, tryWithHeavyWorkAdmission,
  type HeavyWorkAdmissionOptions, type HeavyWorkAdmissionResult } from '../analysis/heavyWorkAdmission.js';
import { REGION_SNAPSHOT_DEFERRED_EXIT_CODE, REGION_SNAPSHOT_TRY_ADMISSION_ARG, type RegionSnapshotStage } from '../regions/snapshotOutcome.js';

const { Pool } = pg;

// Documented MeshCore public channel material, not an application credential.
const DEFAULT_PUBLIC_CHANNEL_KEY = '8b3387e9c5cdea6ac9e5edbaa115cd72';

interface NodeMetaRow {
  node_id: string;
  role: number | null;
  name: string | null;
  lat: number | null;
  lon: number | null;
}

interface UnscopedElementRow {
  relay: number;
  c: string;
}

function reportStage(stage: RegionSnapshotStage): void {
  process.send?.(stage);
}

function buildChannelSecrets(): string[] {
  const secrets = [DEFAULT_PUBLIC_CHANNEL_KEY];
  for (const entry of (process.env['MESHCORE_CHANNEL_SECRETS'] ?? '')
    .split(',').map((value) => value.trim()).filter(Boolean)) {
    const colon = entry.indexOf(':');
    secrets.push(colon > 0 ? entry.slice(colon + 1) : entry);
  }
  return secrets;
}

function indexRelays(nodeRows: NodeMetaRow[]) {
  const nodeRoles = new Map<string, number | null>();
  const prefixIndex = new Map<string, string | null>();
  for (const row of nodeRows) {
    const nodeId = (row.node_id ?? '').trim().toUpperCase();
    if (!/^[0-9A-F]+$/.test(nodeId)) continue;
    nodeRoles.set(nodeId, row.role);
    // Single-byte paths are too ambiguous for identifying a relay.
    for (const length of [4, 6]) {
      if (nodeId.length < length) continue;
      const key = nodeId.slice(0, length);
      // Once ambiguous, a prefix cannot identify a relay during this refresh.
      prefixIndex.set(key, prefixIndex.has(key) ? null : nodeId);
    }
  }
  return { prefixIndex, nodeRoles };
}

function resolveElement(prefixIndex: Map<string, string | null>, element: string): string | null {
  const normalized = element.trim().toUpperCase();
  if (!/^(?:[0-9A-F]{4}|[0-9A-F]{6})$/.test(normalized)) return null;
  return prefixIndex.get(normalized) ?? null;
}

export async function rebuildRegionParticipation(): Promise<void> {
  await rebuildWithAdmission(async options => ({ acquired: true, value: await withHeavyWorkAdmission(options) }));
}

export function tryRebuildRegionParticipation(): Promise<HeavyWorkAdmissionResult<void>> {
  return rebuildWithAdmission(tryWithHeavyWorkAdmission);
}

async function rebuildWithAdmission(
  admit: (options: HeavyWorkAdmissionOptions<void>) => Promise<HeavyWorkAdmissionResult<void>>,
): Promise<HeavyWorkAdmissionResult<void>> {
  const settings = regionRebuildSettings();
  const database = analyticsConnectionOptions(process.env, undefined,
    `-c work_mem=${settings.workMemKb}kB -c enable_bitmapscan=${settings.bitmapScan ? 'on' : 'off'}`);
  if (!database.connectionString) throw new Error('MESHCORE_WORKER_DATABASE_URL or DATABASE_URL is required');
  const { windowDays } = settings;
  const dryRun = process.env['REGION_SCOPE_DRY_RUN'] === '1';
  const probeNames = regionProbeNamesWithEnv(process.env['MESHCORE_REGION_NAMES']);
  const probeRegion = publicRegionProbe(probeNames);
  const channelSecrets = buildChannelSecrets();
  const keyStore = MeshCoreDecoder.createKeyStore({ channelSecrets });

  const pool = new Pool({
    ...database,
    application_name: 'meshcore-regions-rebuild',
    max: 2,
    connectionTimeoutMillis: 5_000,
    statement_timeout: settings.statementTimeoutMs,
    query_timeout: settings.statementTimeoutMs + 1_000,
  });

  try {
    return await admit({ pool, workload: 'region-snapshot', task: async (publisher, yieldAtCheckpoint) => {
    let ownsLock = false;
    let reader: pg.PoolClient | undefined;
    let taskError: { value: unknown } | undefined;
    try {
    ownsLock = (await publisher.query<{ locked: boolean }>(
      "SELECT pg_try_advisory_lock(hashtext('meshcore-region-snapshot-publish')) AS locked",
    )).rows[0]?.locked === true;
    if (!ownsLock) throw new Error('REGION_SNAPSHOT_PUBLISHER_BUSY');
    reader = await pool.connect();
    const source = reader;
    const startedAt = Date.now();
    console.log(`[regions] probe list: ${probeNames.length} names; window ${windowDays}d${dryRun ? ' (dry run)' : ''}`);
    const { metadata: { visibilityGeneration, window, nodeRows, prefixIndex, nodeRoles, unscoped }, heldRows, snapshotMs } =
      await prepareScopedPacketSnapshot(source, settings, async () => {
        const visibilityGeneration = await readPublicResponseGeneration(sql => source.query(sql));
        const { rows: [window] } = await source.query<{cutoff: string}>('SELECT transaction_timestamp()::text AS cutoff');
        reportStage('nodes');
        const { rows: nodeRows } = await source.query<NodeMetaRow>(
          `SELECT DISTINCT ON (node_id) node_id, role, name, lat, lon
             FROM core.nodes
            WHERE network IN (${UKMESH_NETWORK_SQL_LIST})
            ORDER BY node_id, last_seen DESC NULLS LAST
            LIMIT $1`, [settings.maxNodes + 1],
        );
        if (nodeRows.length > settings.maxNodes) throw new Error('REGION_SCOPE_NODE_CAPACITY');
        const { prefixIndex, nodeRoles } = indexRelays(nodeRows);
        // Resolve both supported prefix widths before counting packets. Keep
        // the seven-day sort key small by using a snapshot-local relay index.
        const ids = [...nodeRoles.keys()];
        const prefixes: string[] = [];
        const relays: number[] = [];
        for (const [index, id] of ids.entries()) {
          for (const width of [4, 6]) {
            const prefix = id.slice(0, width);
            if (prefix.length === width && prefixIndex.get(prefix) === id) {
              prefixes.push(prefix);
              relays.push(index);
            }
          }
        }
        reportStage('unscoped-relays');
        await source.query("SELECT set_config('statement_timeout', $1, true)", [`${settings.statementTimeoutMs}ms`]);
        const { rows: unscopedRows } = await source.query<UnscopedElementRow>(
          `SELECT known.relay, count(DISTINCT p.packet_hash) AS c
             FROM mesh.packets p
             CROSS JOIN LATERAL unnest(p.path_hashes) AS hops(e)
             JOIN unnest($1::text[], $2::int[]) AS known(prefix, relay) ON known.prefix = upper(hops.e)
            WHERE p.network IN (${UKMESH_NETWORK_SQL_LIST})
              AND ${publicPacketPrivacySql('p')}
              AND p.route_type = 1
              AND p.path_hash_size_bytes IN (2, 3)
              AND cardinality(p.path_hashes) * p.path_hash_size_bytes <= 64
              AND p.time > transaction_timestamp() - interval '7 days'
              AND p.time <= transaction_timestamp()
              AND length(hops.e) = 2 * p.path_hash_size_bytes
            GROUP BY known.relay`, [prefixes, relays],
        );
        const unscoped = new Map(unscopedRows.map(row => [ids[row.relay]!, Number(row.c)]));
        return { visibilityGeneration, window, nodeRows, prefixIndex, nodeRoles, unscoped };
      });
    reportStage('scoped-packets');
    if (snapshotMs !== undefined) {
      console.log(`[regions] released source snapshot before packet decoding in ${Math.round(snapshotMs)}ms`);
    }
    // Unattributed packets still carry real traffic: group them by where they
    // were heard (observers plus resolved relays) so the dashboard can show the
    // gap geographically without inventing a region name. Nodes that opted out
    // of public display are dropped here, so no cluster geometry is derived
    // from them.
    const nodeInfo = new Map<string, Readonly<LocatedNode>>();
    for (const row of nodeRows) {
      const nodeId = (row.node_id ?? '').trim().toUpperCase();
      if (!nodeId || isPrivateNode(row.name)) continue;
      const lat = row.lat == null ? Number.NaN : Number(row.lat);
      const lon = row.lon == null ? Number.NaN : Number(row.lon);
      if (!Number.isFinite(lat) || !Number.isFinite(lon)) continue;
      nodeInfo.set(nodeId, { nodeId, lat, lon, name: row.name ?? null });
    }
    nodeRows.length = 0;

    const regionTotals = new Map<string, number>();
    const regionFirstSeen = new Map<string, Date>();
    const regionLastSeen = new Map<string, Date>();
    const scopedByNode = new Map<string, Map<string, number>>();
    const scopedTotal = new Map<string, number>();
    const elementStats = new Map<string, number>();
    const unattributed = createUnattributedClusterer({ radiusKm: 60, minPackets: 10 });
    let decodedCount = 0;

    const decodeCache = createRegionDecodeCache(process.env['REGION_DECODE_CACHE_FILE'], probeNames, channelSecrets, raw => {
      const compat = decodePacketCompat(raw, keyStore);
      if (!compat.metadataValid || !compat.transportCodes || compat.routeType !== 0) return null;
      return probeRegion(compat.decoded?.payloadType, compat.decoded?.payload?.raw,
        transportCode0Of(compat.transportCodes));
    });
    const visitScopedPacket = (row: ScopedPacketRow) => {
      const region = row.raw ? decodeCache.resolve(row.raw) : null;
      if (region) {
        decodedCount += 1;
        regionTotals.set(region, (regionTotals.get(region) ?? 0) + 1);
        const first = regionFirstSeen.get(region);
        if (!first || row.t0 < first) regionFirstSeen.set(region, row.t0);
        const last = regionLastSeen.get(region);
        if (!last || row.t1 > last) regionLastSeen.set(region, row.t1);
      }

      const countedNodes = new Set<string>();
      const locatedNodes: LocatedNode[] = [];
      for (const element of row.elems ?? []) {
        if (!element) continue;
        const lengthKey = `elem_len_${element.length}`;
        elementStats.set(lengthKey, (elementStats.get(lengthKey) ?? 0) + 1);
        const nodeId = resolveElement(prefixIndex, element);
        if (!nodeId) {
          const unresolvedKey = `unresolved_len_${element.length}`;
          elementStats.set(unresolvedKey, (elementStats.get(unresolvedKey) ?? 0) + 1);
          continue;
        }
        // Overlapping path prefixes can resolve to the same node in one packet.
        if (countedNodes.has(nodeId)) continue;
        countedNodes.add(nodeId);
        scopedTotal.set(nodeId, (scopedTotal.get(nodeId) ?? 0) + 1);
        if (region) {
          let byRegion = scopedByNode.get(nodeId);
          if (!byRegion) { byRegion = new Map(); scopedByNode.set(nodeId, byRegion); }
          byRegion.set(region, (byRegion.get(region) ?? 0) + 1);
        } else {
          const info = nodeInfo.get(nodeId);
          if (info) locatedNodes.push(info);
        }
      }
      if (!region) {
        for (const observer of row.observers ?? []) {
          const nodeId = observer.trim().toUpperCase();
          if (countedNodes.has(nodeId)) continue;
          const info = nodeInfo.get(nodeId);
          if (!info) continue;
          countedNodes.add(nodeId);
          locatedNodes.push(info);
        }
        unattributed.add({ hash: row.packet_hash, nodes: locatedNodes, firstSeen: row.t0, lastSeen: row.t1 });
      }
    };
    const completedUnit = async (unit: number) => {
      process.send?.({ regionUnit: unit });
      await yieldAtCheckpoint(paused => process.send?.({ regionHandoff: unit, paused }));
    };
    const scopedPacketCount = await (heldRows === undefined
      ? readScopedPackets(source, settings, visitScopedPacket, completedUnit)
      : readHeldScopedPackets(source, heldRows, visitScopedPacket, completedUnit))
      .finally(() => decodeCache.close());
    nodeInfo.clear();
    console.log(`[regions] scoped packets: ${scopedPacketCount} (${Math.round((Date.now() - startedAt) / 1000)}s)`);
    if (scopedPacketCount === 0 && !settings.allowEmpty) throw new Error('no scoped packets found in window; refusing to wipe tables');
    const unattributedPacketCount = scopedPacketCount - decodedCount;
    console.log(`[regions] decoded ${decodedCount}/${scopedPacketCount} (${unattributedPacketCount} unknown)`);
    if (scopedPacketCount > 0 && decodedCount === 0) throw new Error('no scoped packets decoded; refusing to wipe tables');
    const unattributedClusters = unattributed.finish();
    console.log(`[regions] unattributed: ${unattributedPacketCount} packets -> ` +
      `${unattributedClusters.clusters.length} clusters ` +
      `(${unattributedClusters.clusteredPackets} clustered, ` +
      `${unattributedClusters.discardedPackets} below floor, ` +
      `${unattributedClusters.unlocatedPackets} unlocated)`);
    console.log(`[regions] element stats: ${JSON.stringify(Object.fromEntries([...elementStats.entries()].sort()))}`);

    if (heldRows === undefined) await source.query('COMMIT');
    reader.release();
    reader = undefined;
    prefixIndex.clear();
    console.log(`[regions] unscoped relay evidence (7d): ${unscoped.size} nodes, ${[...unscoped.values()].reduce((sum, value) => sum + value, 0)} relay counts`);

    // Region view (members = relays with resolved ids carrying at least
    // MEMBER_MIN_SHARE_PCT of the region's scoped packets).
    interface MemberOutput {
      region: string;
      nodeId: string;
      packets: number;
      role: number | null;
    }
    const members: MemberOutput[] = [];
    const regionView = new Map<string, { memberCount: number; repeaterMemberCount: number }>();
    let memberRowsTotal = 0;
    for (const [nodeId, byRegion] of scopedByNode) {
      for (const [region, count] of byRegion) {
        memberRowsTotal += 1;
        if (!meetsMemberShare(count, regionTotals.get(region) ?? 0)) continue;
        const role = nodeRoles.get(nodeId) ?? null;
        members.push({ region, nodeId, packets: count, role });
        const view = regionView.get(region) ?? { memberCount: 0, repeaterMemberCount: 0 };
        view.memberCount += 1;
        if (role === 2) view.repeaterMemberCount += 1;
        regionView.set(region, view);
      }
    }
    console.log(`[regions] member share floor >=${MEMBER_MIN_SHARE_PCT}%: kept ${members.length}/${memberRowsTotal} member rows`);

    // Node classification over every node with any relay evidence.
    interface ClassificationOutput {
      nodeId: string;
      status: 'green' | 'red';
      evidence: 'scoped' | 'unscoped-only' | 'none';
      scopedPackets: number;
      unscopedPackets7d: number;
      regions: Record<string, number>;
    }
    const classification: ClassificationOutput[] = [];
    const candidateIds = new Set<string>([...scopedTotal.keys(), ...unscoped.keys()]);
    for (const nodeId of candidateIds) {
      const scoped = scopedTotal.get(nodeId);
      const byRegion = scopedByNode.get(nodeId);
      const regions: Record<string, number> = {};
      if (byRegion) {
        for (const [region, count] of [...byRegion.entries()].sort((a, b) => b[1] - a[1])) {
          if (!meetsMemberShare(count, regionTotals.get(region) ?? 0)) continue;
          regions[region] = count;
        }
      }
      classification.push({
        nodeId,
        status: scoped ? 'green' : 'red',
        evidence: scoped ? 'scoped' : (unscoped.get(nodeId) ?? 0) > 0 ? 'unscoped-only' : 'none',
        scopedPackets: scoped ?? 0,
        unscopedPackets7d: unscoped.get(nodeId) ?? 0,
        regions,
      });
    }

    const greenCount = classification.filter((entry) => entry.status === 'green').length;
    const redCount = classification.length - greenCount;
    console.log(`[regions] regions (scoped packets -> members >=${MEMBER_MIN_SHARE_PCT}%):`);
    for (const [region, total] of [...regionTotals.entries()].sort((a, b) => b[1] - a[1])) {
      const view = regionView.get(region) ?? { memberCount: 0, repeaterMemberCount: 0 };
      console.log(`  ${region}: packets=${total} members=${view.memberCount} repeaters=${view.repeaterMemberCount}`);
    }
    console.log(`[regions] classification: green=${greenCount} red=${redCount}`);

    if (dryRun) {
      console.log(JSON.stringify({
        status: 'dry-run',
        scopedPackets: scopedPacketCount,
        decodedPackets: decodedCount,
        regions: regionTotals.size,
        members: members.length,
        classification: classification.length,
        unattributedPackets: unattributedPacketCount,
        unattributedClusters: unattributedClusters.clusters.length,
      }));
      return;
    }

    reportStage('publish');
    const client = publisher;
    try {
      await client.query('BEGIN');
      await client.query("SET LOCAL lock_timeout = '5s'");
      await client.query('DELETE FROM core.region_scope_members');
      await client.query('DELETE FROM core.region_scope_stats');
      await client.query('DELETE FROM core.repeater_scope_status');
      await client.query('DELETE FROM core.region_scope_unattributed');
      await client.query('DELETE FROM core.region_scope_run');

      const regionNames = [...regionTotals.keys()];
      await client.query(
        `INSERT INTO core.region_scope_stats
           (region, packets_total, member_count, repeater_member_count, first_seen, last_seen)
         SELECT region, packets_total, member_count, repeater_member_count, first_seen, last_seen
           FROM unnest($1::text[], $2::int[], $3::int[], $4::int[], $5::timestamptz[], $6::timestamptz[])
             AS t(region, packets_total, member_count, repeater_member_count, first_seen, last_seen)`,
        [
          regionNames,
          regionNames.map((region) => regionTotals.get(region) ?? 0),
          regionNames.map((region) => regionView.get(region)?.memberCount ?? 0),
          regionNames.map((region) => regionView.get(region)?.repeaterMemberCount ?? 0),
          regionNames.map((region) => regionFirstSeen.get(region) ?? null),
          regionNames.map((region) => regionLastSeen.get(region) ?? null),
        ],
      );

      const MEMBER_BATCH = 2_000;
      for (let offset = 0; offset < members.length; offset += MEMBER_BATCH) {
        const batch = members.slice(offset, offset + MEMBER_BATCH);
        await client.query(
          `INSERT INTO core.region_scope_members (region, node_id, packets)
           SELECT region, node_id, packets
             FROM unnest($1::text[], $2::text[], $3::int[]) AS t(region, node_id, packets)`,
          [
            batch.map((member) => member.region),
            batch.map((member) => member.nodeId),
            batch.map((member) => member.packets),
          ],
        );
      }

      const STATUS_BATCH = 2_000;
      for (let offset = 0; offset < classification.length; offset += STATUS_BATCH) {
        const batch = classification.slice(offset, offset + STATUS_BATCH);
        await client.query(
          `INSERT INTO core.repeater_scope_status
             (node_id, status, evidence, scoped_packets, unscoped_packets_7d, regions)
           SELECT node_id, status, evidence, scoped_packets, unscoped_packets_7d, regions::jsonb
             FROM unnest($1::text[], $2::text[], $3::text[], $4::int[], $5::int[], $6::text[])
               AS t(node_id, status, evidence, scoped_packets, unscoped_packets_7d, regions)`,
          [
            batch.map((entry) => entry.nodeId),
            batch.map((entry) => entry.status),
            batch.map((entry) => entry.evidence),
            batch.map((entry) => entry.scopedPackets),
            batch.map((entry) => entry.unscopedPackets7d),
            batch.map((entry) => JSON.stringify(entry.regions)),
          ],
        );
      }

      const clusters = unattributedClusters.clusters;
      if (clusters.length > 0) {
        await client.query(
          `INSERT INTO core.region_scope_unattributed
             (cluster_id, lat, lon, packets, observers, first_seen, last_seen, top_nodes)
           SELECT cluster_id, lat, lon, packets, observers, first_seen, last_seen, top_nodes::jsonb
             FROM unnest($1::text[], $2::float8[], $3::float8[], $4::int[], $5::int[],
                         $6::timestamptz[], $7::timestamptz[], $8::text[])
               AS t(cluster_id, lat, lon, packets, observers, first_seen, last_seen, top_nodes)`,
          [
            clusters.map((cluster) => cluster.id),
            clusters.map((cluster) => cluster.lat),
            clusters.map((cluster) => cluster.lon),
            clusters.map((cluster) => cluster.packets),
            clusters.map((cluster) => cluster.nodeCount),
            clusters.map((cluster) => cluster.firstSeen),
            clusters.map((cluster) => cluster.lastSeen),
            clusters.map((cluster) => JSON.stringify(cluster.topNodes)),
          ],
        );
      }

      await client.query(
        `INSERT INTO core.region_scope_run (id, finished_at, window_days, scoped_packets, decoded_packets, visibility_generation, network)
         VALUES (TRUE, $5::timestamptz, $1, $2, $3, $4, 'ukmesh')`,
        [windowDays, scopedPacketCount, decodedCount, visibilityGeneration, window!.cutoff],
      );
      if (await readPublicResponseGeneration((sql) => client.query(sql)) !== visibilityGeneration) {
        throw new Error('REGION_SNAPSHOT_VISIBILITY_CHANGED');
      }
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw error;
    }

    console.log(JSON.stringify({
      status: 'complete',
      scopedPackets: scopedPacketCount,
      decodedPackets: decodedCount,
      regions: regionTotals.size,
      members: members.length,
      classification: classification.length,
      unattributedPackets: unattributedPacketCount,
      unattributedClusters: unattributedClusters.clusters.length,
      elapsedSeconds: Math.round((Date.now() - startedAt) / 1000),
    }));
    } catch (error) {
      taskError = { value: error };
      throw error;
    } finally {
      reader?.release(true);
      if (ownsLock) {
        try {
          const released = await publisher.query<{ pg_advisory_unlock: boolean }>(
            "SELECT pg_advisory_unlock(hashtext('meshcore-region-snapshot-publish'))",
          );
          if (released.rows[0]?.pg_advisory_unlock !== true) throw new Error('REGION_SNAPSHOT_PUBLISHER_RELEASE');
        } catch (error) {
          if (taskError) throw new AggregateError([taskError.value, error], 'REGION_SNAPSHOT_TASK_AND_RELEASE_FAILED');
          throw error;
        }
      }
    }
    } });
  } finally {
    await pool.end();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const run = async () => {
    if (process.argv.includes(REGION_SNAPSHOT_TRY_ADMISSION_ARG)) {
      const result = await tryRebuildRegionParticipation();
      if (!result.acquired) process.exitCode = REGION_SNAPSHOT_DEFERRED_EXIT_CODE;
    } else {
      await rebuildRegionParticipation();
    }
  };
  run().catch((error: unknown) => {
    console.error('[regions] failed:', error instanceof Error ? error.message : error);
    process.exitCode = 1;
  });
}
