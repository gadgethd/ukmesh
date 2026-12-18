import type { StatsRepository } from './statsRepository.js';
import { readInitialVisibilityGeneration } from '../privacy/initialGeneration.js';
import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import { STATS_CACHE_POLICIES } from './cachePolicies.js';
import {
  CHART_SNAPSHOT_MAX_FUTURE_SKEW_MS,
  CHART_SNAPSHOT_SCHEMA_VERSION,
  validateChartSnapshotPayload,
} from './chartSnapshot.js';
import type { MaskDecodedPathNodesFn } from './maskDecodedPathNodes.js';
import { computeRegionHealth } from './regionHealth.js';
import { MAX_UNIQUE_STATS_INFLIGHT, StatsWorkOverloadedError } from './statsWork.js';

export type ChartCacheEntry = {
  ts: number;
  data: unknown;
  retry?: { delayMs: number; after: number };
};

const FIRST_CHART_RETRY_MS = 60_000;
const MAX_CHART_RETRY_MS = 5 * 60_000;
export const CHART_VISIBILITY_CHECK_MS = 5_000;

const CHANNEL_TRAFFIC_CACHE_TTL_MS = STATS_CACHE_POLICIES.channelTrafficCache.ttlMs;
type CachedChannelTraffic = Array<{
  channel: string;
  count: number;
  pct: number;
}>;

export type ChartServiceDeps = {
  chartsCache: Map<string, ChartCacheEntry>;
  chartsCacheTtlMs: number;
  chartsSnapshotStaleTtlMs?: number;
  chartsInflight: Map<string, Promise<unknown>>;
  repository: Pick<StatsRepository, 'fetchChartsData' | 'fetchChannelTraffic' | 'saveChartSnapshot' | 'loadChartSnapshot'>;
  getPublicVisibilityGeneration: () => Promise<number>;
  maskDecodedPathNodes: MaskDecodedPathNodesFn;
  runHeavyWork?: <T>(workload: string, task: () => Promise<T>) => Promise<T>;
};

export function createChartService(
  deps: ChartServiceDeps,
  admitObserverWork: () => () => void,
  getInitialSummaryWarmup: () => Promise<void> | undefined,
) {
  const {
    chartsCache,
    chartsCacheTtlMs,
    chartsSnapshotStaleTtlMs = Math.max(chartsCacheTtlMs, 6 * 60 * 60_000),
    chartsInflight,
    repository,
    getPublicVisibilityGeneration,
    maskDecodedPathNodes,
    runHeavyWork = async (_workload, task) => task(),
  } = deps;
  let closed = false;
  const channelTrafficCache = new BoundedTtlMap<string, {
    ts: number;
    data: CachedChannelTraffic;
  }>(STATS_CACHE_POLICIES.channelTrafficCache);
  const channelTrafficInflight = new Map<string, Promise<CachedChannelTraffic>>();

  const PAYLOAD_LABELS: Record<number, string> = {
    0: 'Request', 1: 'Response', 2: 'DM', 3: 'Ack',
    4: 'Advert', 5: 'GroupText', 6: 'GroupData',
    7: 'AnonReq', 8: 'Path', 9: 'Trace', 11: 'Control',
  };
  const ROUTE_LABELS: Record<string, { label: string; description: string }> = {
    '0': {
      label: 'Transport Flood',
      description: 'Flood packet with region/scope transport codes',
    },
    '1': {
      label: 'Flood',
      description: 'Broadcast flood packet without transport codes',
    },
    '2': {
      label: 'Direct',
      description: 'Directed route packet without transport codes',
    },
    '3': {
      label: 'Transport Direct',
      description: 'Directed route packet with region/scope transport codes',
    },
    Unknown: {
      label: 'Unknown',
      description: 'Route type was not decoded from the raw packet',
    },
  };
  const chartSnapshotLoads = new Map<
    string,
    Promise<{ ts: number; data: unknown } | undefined>
  >();
  const requestedChartScopes = new Map<string, {
    network: string | undefined;
    generation: number;
    lastRequestedAt: number;
    retryAfter: number;
  }>();
  let checkingChartVisibility = false;
  const fmtHour = (ts: Date | string) => {
    // Machine-readable ISO for the client: axis labels are formatted in the
    // viewer's local timezone (never format display strings server-side).
    const d = new Date(ts);
    return Number.isFinite(d.getTime()) ? d.toISOString() : String(ts);
  };
  const fmtHourMinute = (ts: Date | string) => {
    const d = new Date(ts);
    return Number.isFinite(d.getTime()) ? d.toISOString() : String(ts);
  };
  const fmtDay = (ts: Date | string) => {
    const d = new Date(ts);
    return Number.isFinite(d.getTime()) ? d.toISOString() : String(ts);
  };
  const decodeTransportCodes = (raw: unknown) => {
    const hex = String(raw ?? '').trim().toUpperCase();
    if (!/^[0-9A-F]{8}$/.test(hex)) {
      return {
        raw: hex || 'Unknown',
        scopeCode: null,
        scopeCodeHex: null,
        returnCode: null,
        returnCodeHex: null,
      };
    }
    const scopeCode = Number.parseInt(`${hex.slice(2, 4)}${hex.slice(0, 2)}`, 16);
    const returnCode = Number.parseInt(`${hex.slice(6, 8)}${hex.slice(4, 6)}`, 16);
    return {
      raw: hex,
      scopeCode,
      scopeCodeHex: `0x${scopeCode.toString(16).toUpperCase().padStart(4, '0')}`,
      returnCode,
      returnCodeHex: `0x${returnCode.toString(16).toUpperCase().padStart(4, '0')}`,
    };
  };

  function refreshCachedRegionHealth(data: unknown): unknown {
    if (!data || typeof data !== 'object') return data;
    const current = data as {
      observerRegions?: Array<{
        activeObservers: number;
        observers: number;
        packets24h: number;
        lastPacketAt: string | null;
        [key: string]: unknown;
      }>;
    };
    if (!Array.isArray(current.observerRegions)) return data;
    return {
      ...current,
      observerRegions: current.observerRegions.map((region) => ({
        ...region,
        health: computeRegionHealth({
          activeObservers: region.activeObservers,
          observers: region.observers,
          packets24h: region.packets24h,
          lastPacketAt: region.lastPacketAt,
        }),
      })),
    };
  }

  async function getChannelTraffic(
    network: string | undefined,
    observer: string | undefined,
    visibilityGeneration: number,
  ): Promise<CachedChannelTraffic> {
    const key = `${network ?? 'all'}:${observer ?? ''}:v${visibilityGeneration}`;
    const cached = observer ? undefined : channelTrafficCache.get(key);
    if (cached && Date.now() - cached.ts < CHANNEL_TRAFFIC_CACHE_TTL_MS) return cached.data;
    const existing = channelTrafficInflight.get(key);
    if (existing) return existing;
    if (channelTrafficInflight.size >= MAX_UNIQUE_STATS_INFLIGHT) {
      throw new StatsWorkOverloadedError();
    }
    const tracked = repository.fetchChannelTraffic(network, observer)
      .then((result) => {
        const data = result.rows.map((r) => {
          const count = Number(r.count ?? 0);
          const total = Number(r.total_count ?? 0);
          return {
            channel: String(r.channel ?? 'Unknown'),
            count,
            pct: total > 0 ? Number(((count / total) * 100).toFixed(1)) : 0,
          };
        });
        if (!observer) channelTrafficCache.set(key, { ts: Date.now(), data });
        return data;
      })
      .finally(() => {
        if (channelTrafficInflight.get(key) === tracked) {
          channelTrafficInflight.delete(key);
        }
      });
    channelTrafficInflight.set(key, tracked);
    return tracked;
  }

  async function computeChartsData(
    network: string | undefined,
    observer: string | undefined,
    visibilityGeneration: number,
  ): Promise<unknown> {
    const {
      windowEnd, phResult, pdResult, rhResult, rdResult,
      ptResult, hdResult, pcResult, sumResult, orSummaryResult, orSeriesResult,
      pathHashWidthsResult, multibyteSummaryResult, observerDiversityResult, signalSummaryResult,
      routeTypesResult, transportCodesResult, pathDecodeTrendResult,
    } = await repository.fetchChartsData(network, observer, visibilityGeneration);

    const peakRow = phResult.rows.reduce(
      (best: any, r: any) => (Number(r.count) > Number(best?.count ?? 0) ? r : best),
      null,
    );

    const observerRegionsByIata = new Map<string, {
      iata: string;
      activeObservers: number;
      observers: number;
      packets24h: number;
      packets7d: number;
      lastPacketAt: string | null;
      series: { day: string; count: number }[];
      health: ReturnType<typeof computeRegionHealth>;
    }>();

    for (const row of orSummaryResult.rows) {
      const iata = String(row.iata ?? 'UNK');
      observerRegionsByIata.set(iata, {
        iata,
        activeObservers: Number(row.active_observers ?? 0),
        observers: Number(row.observers ?? 0),
        packets24h: Number(row.packets_24h ?? 0),
        packets7d: Number(row.packets_7d ?? 0),
        lastPacketAt: row.last_packet_at ?? null,
        series: [],
        health: computeRegionHealth({
          activeObservers: Number(row.active_observers ?? 0),
          observers: Number(row.observers ?? 0),
          packets24h: Number(row.packets_24h ?? 0),
          lastPacketAt: row.last_packet_at ?? null,
        }),
      });
    }

    for (const row of orSeriesResult.rows) {
      const iata = String(row.iata ?? 'UNK');
      const region = observerRegionsByIata.get(iata);
      if (!region) continue;
      region.series.push({ day: fmtDay(row.day), count: Number(row.count ?? 0) });
    }

    const widthToBucket: Record<number, 'one_byte' | 'two_byte' | 'three_byte'> = { 2: 'one_byte', 4: 'two_byte', 6: 'three_byte' };
    const pathHashStats = { one_byte: 0, two_byte: 0, three_byte: 0 };
    for (const row of pathHashWidthsResult.rows) {
      const width = Number(row.hash_hex_len ?? 0);
      const bucket = widthToBucket[width];
      if (!bucket) continue;
      pathHashStats[bucket] += Number(row.hop_count ?? 0);
    }

    const multibyteRow = multibyteSummaryResult.rows[0];
    const latestFullyDecodedNodes = maskDecodedPathNodes(multibyteRow?.latest_fully_decoded_nodes);
    const longestFullyDecodedNodes = maskDecodedPathNodes(multibyteRow?.longest_fully_decoded_nodes);
    // The ingest ledger admits each observation ID once. Distinct receptions
    // of a packet (even without an identified receiver) contribute separately.
    // Summing these exact bins avoids a race with a second scan during intake.
    const totalPackets24h = phResult.rows.reduce((sum, row) => sum + Number(row.count), 0);
    const totalPackets7d = pdResult.rows.reduce((sum, row) => sum + Number(row.count), 0);
    const channelTrafficRows = await getChannelTraffic(
      network,
      observer,
      visibilityGeneration,
    );
    const observerDiversityRow = observerDiversityResult.rows[0] as any;
    const signalSummaryRow = signalSummaryResult.rows[0] as any;
    const totalDiversityPackets = Number(observerDiversityRow?.total_packets ?? 0);
    const singleObserverPackets = Number(observerDiversityRow?.single_observer_packets ?? 0);

    return {
      snapshot: {
        status: 'complete',
        schemaVersion: CHART_SNAPSHOT_SCHEMA_VERSION,
        scopeKind: observer ? 'observer' : 'network',
        generatedAt: new Date().toISOString(),
        windowEnd,
        scope: network ?? 'ukmesh',
        visibilityGeneration,
      },
      packetsPerHour: phResult.rows.map(r => ({ hour: fmtHourMinute((r as any).hour), count: Number((r as any).count) })),
      packetsPerDay: pdResult.rows.map(r => ({ day: fmtDay((r as any).day), count: Number((r as any).count) })),
      radiosPerHour: rhResult.rows.map(r => ({ hour: fmtHourMinute((r as any).hour), count: Number((r as any).count) })),
      radiosPerDay: rdResult.rows.map(r => ({ day: fmtDay((r as any).day), count: Number((r as any).count) })),
      packetTypes: ptResult.rows.map(r => ({ label: PAYLOAD_LABELS[Number((r as any).packet_type)] ?? `Type${(r as any).packet_type}`, count: Number((r as any).count) })),
      hopDistribution: hdResult.rows.map(r => ({ hops: Number((r as any).hops), count: Number((r as any).count) })),
      topChatters: [],
      prefixCollisions: pcResult.rows.map(r => ({ prefix: String((r as any).prefix ?? '').toUpperCase(), repeats: Number((r as any).repeats) })),
      channelTraffic: channelTrafficRows.map((row) => ({
        ...row,
        allPct: totalPackets24h > 0 ? Number(((row.count / totalPackets24h) * 100).toFixed(1)) : 0,
      })),
      observerRegions: Array.from(observerRegionsByIata.values()),
      pathHashes: {
        last24hHops: pathHashStats,
        multibytePackets24h: Number(multibyteRow?.multibyte_packets_24h ?? 0),
        fullyDecodedMultibyte24h: Number(multibyteRow?.fully_decoded_multibyte_24h ?? 0),
        latestMultibyteAt: multibyteRow?.latest_multibyte_at ?? null,
        latestMultibyteHash: multibyteRow?.latest_multibyte_hash ?? null,
        latestFullyDecodedAt: multibyteRow?.latest_fully_decoded_at ?? null,
        latestFullyDecodedHash: multibyteRow?.latest_fully_decoded_hash ?? null,
        latestFullyDecodedHops: Number(multibyteRow?.latest_fully_decoded_hops ?? 0) || null,
        latestFullyDecodedPath: multibyteRow?.latest_fully_decoded_path ?? null,
        latestFullyDecodedNodes,
        longestFullyDecodedAt: multibyteRow?.longest_fully_decoded_at ?? null,
        longestFullyDecodedHash: multibyteRow?.longest_fully_decoded_hash ?? null,
        longestFullyDecodedHops: Number(multibyteRow?.longest_fully_decoded_hops ?? 0) || null,
        longestFullyDecodedPath: multibyteRow?.longest_fully_decoded_path ?? null,
        longestFullyDecodedNodes,
      },
      observerDiversity: {
        averageObserversPerPacket: Number(Number(observerDiversityRow?.avg_observers ?? 0).toFixed(2)),
        maxObserversPerPacket: Number(observerDiversityRow?.max_observers ?? 0),
        totalPackets24h: totalDiversityPackets,
        singleObserverPackets24h: singleObserverPackets,
        singleObserverPct24h: totalDiversityPackets > 0
          ? Number(((singleObserverPackets / totalDiversityPackets) * 100).toFixed(1))
          : 0,
      },
      signalSummary: {
        avgRssi: signalSummaryRow?.avg_rssi == null ? null : Number(Number(signalSummaryRow.avg_rssi).toFixed(1)),
        medianRssi: signalSummaryRow?.median_rssi == null ? null : Number(Number(signalSummaryRow.median_rssi).toFixed(1)),
        avgSnr: signalSummaryRow?.avg_snr == null ? null : Number(Number(signalSummaryRow.avg_snr).toFixed(1)),
        medianSnr: signalSummaryRow?.median_snr == null ? null : Number(Number(signalSummaryRow.median_snr).toFixed(1)),
        rssiSamples24h: Number(signalSummaryRow?.rssi_samples ?? 0),
        snrSamples24h: Number(signalSummaryRow?.snr_samples ?? 0),
      },
      routeTypes: routeTypesResult.rows.map((r: any) => ({
        label: ROUTE_LABELS[String(r.route_type ?? 'Unknown')]?.label ?? `Route ${r.route_type}`,
        description: ROUTE_LABELS[String(r.route_type ?? 'Unknown')]?.description ?? 'Unrecognised route type',
        routeType: r.route_type,
        count: Number(r.count ?? 0),
      })),
      transportCodes: transportCodesResult.rows.map((r: any) => {
        const decoded = decodeTransportCodes(r.transport_code);
        const regionScope = r.region_scope == null ? null : String(r.region_scope);
        return {
          ...decoded,
          regionScope,
          label: regionScope
            ? `${regionScope} scope`
            : decoded.scopeCodeHex
              ? `Scope ${decoded.scopeCodeHex}`
              : decoded.raw,
          description: decoded.returnCode && decoded.returnCode > 0
            ? `Return/home ${decoded.returnCodeHex}`
            : 'No return/home region code',
          count: Number(r.count ?? 0),
        };
      }),
      pathDecodeTrend: pathDecodeTrendResult.rows.map((r: any) => {
        const multibyte = Number(r.multibyte_count ?? 0);
        const fullyDecoded = Number(r.fully_decoded_count ?? 0);
        return {
          day: fmtDay(r.day),
          multibyte,
          fullyDecoded,
          decodedPct: multibyte > 0 ? Number(((fullyDecoded / multibyte) * 100).toFixed(1)) : 0,
        };
      }),
      summary: {
        totalPackets24h,
        totalPackets7d,
        uniqueRadios24h: Number(sumResult.rows[0]?.unique_radios_24h ?? 0),
        peakHour: peakRow ? fmtHour((peakRow as any).hour) : null,
        peakHourCount: peakRow ? Number((peakRow as any).count) : 0,
      },
    };
  }

  function getCachedCharts(key: string, visibilityGeneration: number): ChartCacheEntry | undefined {
    const cached = chartsCache.get(key);
    if (!cached) return undefined;
    const ageMs = Date.now() - cached.ts;
    if (
      (cached.data as { snapshot?: { visibilityGeneration?: number } } | null)?.snapshot?.visibilityGeneration !== visibilityGeneration
      || !Number.isFinite(cached.ts)
      || ageMs < -CHART_SNAPSHOT_MAX_FUTURE_SKEW_MS
    ) {
      chartsCache.delete(key);
      return undefined;
    }
    return cached;
  }

  async function loadPersistedCharts(
    scope: string,
    key: string,
    visibilityGeneration: number,
  ): Promise<{ ts: number; data: unknown } | undefined> {
    const existing = chartSnapshotLoads.get(key);
    if (existing) return existing;
    let load!: Promise<{ ts: number; data: unknown } | undefined>;
    load = repository.loadChartSnapshot(scope, visibilityGeneration)
      .then((row) => {
        if (
          !row
          || row.scope_key !== scope
          || Number(row.visibility_generation) !== visibilityGeneration
        ) {
          return undefined;
        }
        const validated = validateChartSnapshotPayload(
          row.payload,
          scope,
          chartsSnapshotStaleTtlMs,
          Date.now(),
          visibilityGeneration,
          { allowExpired: true },
        );
        const storedGeneratedAtMs = new Date(row.generated_at).getTime();
        if (
          !validated
          || !Number.isFinite(storedGeneratedAtMs)
          || Math.abs(storedGeneratedAtMs - validated.generatedAtMs) > 1_000
        ) {
          console.warn(`[stats] ignored invalid persisted chart snapshot scope=${scope}`);
          return undefined;
        }
        const cached = { ts: validated.generatedAtMs, data: validated.payload };
        if (!closed) chartsCache.set(key, cached);
        return cached;
      })
      .catch((error: unknown) => {
        console.warn(
          `[stats] persisted chart snapshot load failed scope=${scope}:`,
          error instanceof Error ? error.message : 'unknown error',
        );
        return undefined;
      })
      .finally(() => {
        if (chartSnapshotLoads.get(key) === load) chartSnapshotLoads.delete(key);
      });
    chartSnapshotLoads.set(key, load);
    return load;
  }

  function beginCanonicalChartRefresh(
    network: string | undefined,
    scope: string,
    maximumAgeMs = chartsCacheTtlMs,
  ): Promise<unknown> {
    const existing = chartsInflight.get(scope);
    if (existing) return existing;
    if (chartsInflight.size >= MAX_UNIQUE_STATS_INFLIGHT) {
      throw new StatsWorkOverloadedError();
    }
    const refreshStartedAt = Date.now();
    let refreshGeneration: number | undefined;
    let refresh!: Promise<unknown>;
    refresh = (async () => {
      const initialStatsWarmup = getInitialSummaryWarmup();
      if (initialStatsWarmup) {
        await initialStatsWarmup.catch(() => {
          // Chart refresh can still proceed if the lightweight warmup failed.
        });
      }
      return runHeavyWork(`chart-refresh:${scope}`, async () => {
        // Admission may wait behind fixture preparation or another process.
        // Resolve authority only once this task owns the analytical boundary.
        const visibilityGeneration = await getPublicVisibilityGeneration();
        refreshGeneration = visibilityGeneration;
        const key = `${scope}:v${visibilityGeneration}`;
        // Another replica may have refreshed this scope while its slot was queued.
        const durable = await loadPersistedCharts(scope, key, visibilityGeneration);
        if (durable && Date.now() - durable.ts <= maximumAgeMs) return durable.data;
        console.log(`[stats] chart refresh started scope=${scope} visibilityGeneration=${visibilityGeneration}`);
        const data = await computeChartsData(network, undefined, visibilityGeneration);
        const validated = validateChartSnapshotPayload(
          data,
          scope,
          chartsSnapshotStaleTtlMs,
          Date.now(),
          visibilityGeneration,
        );
        if (!validated) {
          throw new Error('computed chart snapshot failed completeness validation');
        }
        const published = await repository.saveChartSnapshot(
          scope,
          validated.payload,
          visibilityGeneration,
          chartsSnapshotStaleTtlMs,
        ).catch((error: unknown) => {
          // A transient persistence failure must not discard a newly completed
          // in-memory response, but it is visible for operators and retried on
          // the next successful refresh.
          console.warn(
            `[stats] chart snapshot persistence failed scope=${scope}:`,
            error instanceof Error ? error.message : 'unknown error',
          );
          return false;
        });
        if (!published) {
          throw new Error('chart snapshot privacy generation changed before publication');
        }
        if (!closed) chartsCache.set(key, { ts: validated.generatedAtMs, data: validated.payload });
        console.log(
          `[stats] chart refresh published scope=${scope} visibilityGeneration=${visibilityGeneration} durationMs=${Date.now() - refreshStartedAt}`,
        );
        return validated.payload;
      });
    })().catch((error: unknown) => {
      if (!closed && refreshGeneration !== undefined) {
        const key = `${scope}:v${refreshGeneration}`;
        const cached = getCachedCharts(key, refreshGeneration);
        if (cached) {
          const delayMs = cached.retry ? Math.min(cached.retry.delayMs * 2, MAX_CHART_RETRY_MS) : FIRST_CHART_RETRY_MS;
          chartsCache.set(key, { ...cached, retry: { delayMs, after: Date.now() + delayMs } });
        }
      }
      console.warn(
        `[stats] chart refresh failed scope=${scope} visibilityGeneration=${refreshGeneration ?? 'unavailable'} durationMs=${Date.now() - refreshStartedAt}:`,
        error instanceof Error ? error.message : 'unknown error',
      );
      throw error;
    }).finally(() => {
      if (chartsInflight.get(scope) === refresh) chartsInflight.delete(scope);
    });
    chartsInflight.set(scope, refresh);
    return refresh;
  }

  async function refreshChartsAfterVisibilityChange(): Promise<void> {
    if (closed || checkingChartVisibility || !requestedChartScopes.size) return;
    const now = Date.now();
    for (const [scope, request] of requestedChartScopes) {
      if (now - request.lastRequestedAt > chartsCacheTtlMs) requestedChartScopes.delete(scope);
    }
    if (!requestedChartScopes.size) return;
    checkingChartVisibility = true;
    try {
      const generation = await getPublicVisibilityGeneration();
      if (closed) return;
      for (const [scope, request] of requestedChartScopes) {
        if (request.generation === generation || request.retryAfter > now || chartsInflight.has(scope)) continue;
        const key = `${scope}:v${generation}`;
        if (getCachedCharts(key, generation)) {
          request.generation = generation;
          continue;
        }
        if (chartsInflight.size >= MAX_UNIQUE_STATS_INFLIGHT) break;
        request.retryAfter = now + FIRST_CHART_RETRY_MS;
        // The durable publisher still requires the exact current generation.
        // Start rebuilding recently requested charts before the next HTTP read.
        void beginCanonicalChartRefresh(request.network, scope).then(() => {
          if (getCachedCharts(key, generation)) request.generation = generation;
        }).catch(() => { /* The publisher records refresh failures. */ });
      }
    } catch {
      // Pending rematerialization closes the authority check. Poll again once
      // it settles, without attempting to serve charts from the previous policy.
    } finally {
      checkingChartVisibility = false;
    }
  }

  async function getCharts(network: string | undefined, observer: string | undefined, initialGeneration?: number): Promise<unknown> {
    if (observer) {
      const releaseObserverWork = admitObserverWork();
      try {
        for (let attempt = 0; attempt < 2; attempt += 1) {
          const visibilityGeneration = await readInitialVisibilityGeneration(getPublicVisibilityGeneration, attempt === 0 ? initialGeneration : undefined);
          const data = await computeChartsData(network, observer, visibilityGeneration);
          if (await getPublicVisibilityGeneration() === visibilityGeneration) return data;
        }
        throw new Error('chart privacy generation changed during observer computation');
      } finally {
        releaseObserverWork();
      }
    }
    const scope = `${network ?? 'ukmesh'}`;
    const visibilityGeneration = await readInitialVisibilityGeneration(getPublicVisibilityGeneration, initialGeneration);
    if (!closed) {
      const request = requestedChartScopes.get(scope);
      if (request) {
        request.lastRequestedAt = Date.now();
      } else if (requestedChartScopes.size < MAX_UNIQUE_STATS_INFLIGHT) {
        requestedChartScopes.set(scope, { network, generation: visibilityGeneration, lastRequestedAt: Date.now(), retryAfter: 0 });
      }
    }
    const key = `${scope}:v${visibilityGeneration}`;
    let cached = getCachedCharts(key, visibilityGeneration);
    if (!cached) {
      // Durable complete snapshots are loaded before any analytical query. A
      // cold process can therefore answer immediately and refresh in the
      // background, while observer-scoped data never crosses this boundary.
      cached = await loadPersistedCharts(scope, key, visibilityGeneration);
    }
    if (cached && Date.now() - cached.ts <= chartsCacheTtlMs) {
      // The normal cadence governs regeneration. The longer durable lifetime
      // permits an immediate stale response while one background refresh runs.
      const refreshed = refreshCachedRegionHealth(cached.data);
      if (!closed) chartsCache.set(key, { ts: cached.ts, data: refreshed });
      return refreshed;
    }

    if (cached?.retry && Date.now() < cached.retry.after) return refreshCachedRegionHealth(cached.data);

    let promise: Promise<unknown>;
    try {
      promise = beginCanonicalChartRefresh(network, scope);
    } catch (error) {
      if (cached) return refreshCachedRegionHealth(cached.data);
      throw error;
    }
    if (cached) {
      // Age-based refresh can serve the last complete snapshot for this generation.
      // Serve it while one refresh runs, and retain it if that refresh fails.
      void promise.catch(() => { /* retain the last successful value */ });
      return refreshCachedRegionHealth(cached.data);
    }
    const result = await promise;
    const generation = (result as { snapshot?: { visibilityGeneration?: number } } | null)?.snapshot?.visibilityGeneration;
    if (generation !== await getPublicVisibilityGeneration()) {
      throw new Error('chart privacy generation changed before delivery');
    }
    return result;
  }

  async function prepareChartSnapshot(network: string, minimumRemainingMs = 0): Promise<void> {
    if (!Number.isSafeInteger(minimumRemainingMs) || minimumRemainingMs < 0 || minimumRemainingMs >= chartsCacheTtlMs) {
      throw new RangeError('chart preparation freshness reserve must fit inside the snapshot lifetime');
    }
    const maximumAgeMs = chartsCacheTtlMs - minimumRemainingMs;
    const generation = await getPublicVisibilityGeneration();
    const cached = await loadPersistedCharts(network, `${network}:v${generation}`, generation);
    if (cached && Date.now() - cached.ts <= maximumAgeMs && await getPublicVisibilityGeneration() === generation) return;
    await beginCanonicalChartRefresh(network, network, maximumAgeMs);
    const latest = await getPublicVisibilityGeneration();
    const stored = await loadPersistedCharts(network, `${network}:v${latest}`, latest);
    if (!stored || Date.now() - stored.ts > maximumAgeMs || await getPublicVisibilityGeneration() !== latest) {
      throw new Error('current durable chart snapshot is unavailable');
    }
  }

  return {
    close() {
      closed = true;
      requestedChartScopes.clear();
      chartSnapshotLoads.clear();
      channelTrafficCache.shutdown();
      channelTrafficCache.clear();
      channelTrafficInflight.clear();
    },
    getCharts,
    prepareChartSnapshot,
    refreshChartsAfterVisibilityChange,
  };
}
