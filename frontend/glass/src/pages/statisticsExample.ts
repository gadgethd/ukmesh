import type { ChartData } from '../components/stats/StatsPrimitives.js';

// Only the values the public page presents. No identities, observer data,
// credentials or raw packet fields in the fixture or in the live cache.
export type Statistics = Pick<ChartData,
  'summary' | 'packetsPerHour' | 'packetsPerDay' | 'radiosPerHour' | 'radiosPerDay' |
  'packetTypes' | 'hopDistribution' | 'signalSummary' | 'pathDecodeTrend'
> & {
  routeTypes: Pick<ChartData['routeTypes'][number], 'label' | 'count'>[];
  channelTraffic: Pick<ChartData['channelTraffic'][number], 'channel' | 'count'>[];
  transportCodes: Pick<ChartData['transportCodes'][number], 'label' | 'count'>[];
  pathHashes: Pick<ChartData['pathHashes'], 'last24hHops' | 'multibytePackets24h' | 'fullyDecodedMultibyte24h'>;
};

function split(total: number, weights: number[]) {
  const sum = weights.reduce((a, b) => a + b);
  let used = 0;
  return weights.map((weight, i) => {
    const count = i === weights.length - 1 ? total - used : Math.floor(total * weight / sum);
    used += count;
    return count;
  });
}

const start = Date.UTC(2026, 11, 7);
const hour = 3_600_000;
const hours = [4617, 4202, 4024, 3968, 4277, 4720, 6789, 8033, 9554, 9208, 8820, 9464,
  11063, 10131, 8453, 9045, 9399, 11680, 12421, 14028, 12355, 10413, 8058, 6208];
const packetsPerHour = hours.map((count, i) => ({ hour: new Date(start + i * hour).toISOString(), count }));
const radiosPerHour = packetsPerHour.map(({ hour, count }, i) => ({ hour, count: Math.round(count * .046) + (i % 5) * 13 }));
const peak = packetsPerHour.reduce((best, row) => row.count > best.count ? row : best);
const total = hours.reduce((a,b) => a + b);
const days = [185741, 188915, 169080, 192506, 216047, 227503, total];
const packetsPerDay = days.map((count, i) => ({ day: new Date(start - (6 - i) * 24 * hour).toISOString(), count }));
const radios = [1156, 1228, 1139, 1293, 1558, 1604, 1487];
const radiosPerDay = packetsPerDay.map(({ day }, i) => ({ day, count: radios[i] }));
const week = days.reduce((a,b) => a + b);
const byType = split(total, [47, 27, 13, 7, 6]);
const byRoute = split(total, [56, 31, 10, 3]);
const byChannel = split(byType[2], [61, 21, 12, 6]);
const byScope = split(byRoute[1], [45, 24, 16, 10, 5]);
const pathDecodeTrend = packetsPerDay.map(({ day, count }, i) => {
  const multibyte = Math.floor(count * (62 + i) / 100);
  const fullyDecoded = Math.floor(multibyte * [68, 73, 69, 72, 74, 78, 76][i] / 100);
  return { day, multibyte, fullyDecoded, decodedPct: 100 * fullyDecoded / multibyte };
});
const lastDay = pathDecodeTrend[6];

export const exampleStatistics: Statistics = {
  summary: {
    totalPackets24h: total, totalPackets7d: week, uniqueRadios24h: radios[6],
    peakHour: peak.hour, peakHourCount: peak.count,
  },
  packetsPerHour, packetsPerDay, radiosPerHour, radiosPerDay,
  packetTypes: ['Adverts', 'Direct messages', 'Channel messages', 'Acknowledgements', 'Other']
    .map((label, i) => ({ label, count: byType[i] })),
  routeTypes: ['Flood', 'Scoped flood', 'Direct', 'Transport direct']
    .map((label, i) => ({ label, count: byRoute[i] })),
  channelTraffic: ['Public', 'general', 'signal', 'Encrypted']
    .map((channel, i) => ({ channel, count: byChannel[i] })),
  transportCodes: ['#sco', '#yorkshire', '#eng-ne', '#northwest', 'Other scopes']
    .map((label, i) => ({ label, count: byScope[i] })),
  pathHashes: {
    last24hHops: { one_byte: 71157, two_byte: 263619, three_byte: 190815 },
    multibytePackets24h: lastDay.multibyte, fullyDecodedMultibyte24h: lastDay.fullyDecoded,
  },
  hopDistribution: split(week, [12, 16, 21, 19, 14, 10, 5, 2, 1]).map((count, hops) => ({ count, hops })),
  pathDecodeTrend,
  signalSummary: { avgRssi: -106.8, medianRssi: -109, avgSnr: 2.1, medianSnr: 3.5,
    rssiSamples24h: 191375, snrSamples24h: 190888 },
};
