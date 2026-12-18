import type { Statistics } from '../pages/statisticsExample.js';
import { isChartSnapshot } from '../pages/statsState.js';
import { isCount, isOverview, type OverviewData } from '../pages/statsWindow.js';
import type { PublicScope } from '../utils/scope.js';

export type NetworkStatistics = OverviewData & Statistics;

// Keep display values only. The full API response can also contain path
// hashes, node locations and an observer breakdown which Glass never uses.
export function overviewReading(value: unknown, scope: PublicScope): OverviewData | undefined {
  if (!isOverview(value, scope)) return;
  const { status, visibilityGeneration, scopeKind, scope: network, windowEnd, generatedAt } = value.snapshot;
  const { totalPackets24h, uniqueRadios24h } = value.summary;
  return {
    snapshot: { status, visibilityGeneration, scopeKind, scope: network, windowEnd, generatedAt },
    summary: { totalPackets24h, uniqueRadios24h },
    packetsPerHour: value.packetsPerHour.map(({ hour, count }) => ({ hour, count })),
  };
}

export function statisticsReading(value: unknown, scope: PublicScope): NetworkStatistics | undefined {
  const overview = overviewReading(value, scope);
  if (!overview || !isChartSnapshot(value, scope.privacyGeneration)
      || !isCount(value.summary.totalPackets7d) || !isCount(value.summary.peakHourCount)) return;
  const { totalPackets7d, peakHour, peakHourCount } = value.summary;
  const { multibytePackets24h, fullyDecodedMultibyte24h, last24hHops } = value.pathHashes;
  const { one_byte, two_byte, three_byte } = last24hHops;
  const { avgRssi, medianRssi, avgSnr, medianSnr, rssiSamples24h, snrSamples24h } = value.signalSummary;
  const daily = ({ day, count }: { day: string; count: number }) => ({ day, count });
  const labelled = ({ label, count }: { label: string; count: number }) => ({ label, count });
  return {
    ...overview,
    summary: { ...overview.summary, totalPackets7d, peakHour, peakHourCount },
    packetsPerDay: value.packetsPerDay.map(daily),
    radiosPerDay: value.radiosPerDay.map(daily),
    radiosPerHour: value.radiosPerHour.map(({ hour, count }) => ({ hour, count })),
    packetTypes: value.packetTypes.map(labelled),
    routeTypes: value.routeTypes.map(labelled),
    transportCodes: value.transportCodes.map(labelled),
    channelTraffic: value.channelTraffic.map(({ channel, count }) => ({ channel, count })),
    hopDistribution: value.hopDistribution.map(({ hops, count }) => ({ hops, count })),
    pathHashes: { multibytePackets24h, fullyDecodedMultibyte24h, last24hHops: { one_byte, two_byte, three_byte } },
    pathDecodeTrend: value.pathDecodeTrend.map(({ day, multibyte, fullyDecoded, decodedPct }) =>
      ({ day, multibyte, fullyDecoded, decodedPct })),
    signalSummary: { avgRssi, medianRssi, avgSnr, medianSnr, rssiSamples24h, snrSamples24h },
  };
}
