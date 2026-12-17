import test from 'node:test';
import assert from 'node:assert/strict';
import { exampleStatistics as data } from './statisticsExample.js';

const sum = (rows: { count: number }[]) => rows.reduce((count, row) => count + row.count, 0);
test('illustrative statistics agree across all windows and breakdowns', () => {
  assert.equal(data.packetsPerHour.length, 24);
  assert.equal(data.packetsPerDay.length, 7);
  for (const rows of [data.packetsPerHour, data.routeTypes, data.packetTypes]) {
    assert.equal(sum(rows), data.summary.totalPackets24h);
  }
  assert.equal(data.packetsPerDay[6]?.count, data.summary.totalPackets24h);
  assert.equal(data.summary.peakHourCount, Math.max(...data.packetsPerHour.map(row => row.count)));
  assert.equal(data.summary.uniqueRadios24h, data.radiosPerDay[6]?.count);
  assert.equal(sum(data.packetsPerDay), data.summary.totalPackets7d);
  assert.equal(sum(data.hopDistribution), data.summary.totalPackets7d);
  assert.equal(sum(data.channelTraffic), data.packetTypes.find(t => t.label === 'Channel messages')?.count);
  assert.equal(sum(data.transportCodes), data.routeTypes.find(t => t.label === 'Scoped flood')?.count);
  assert.equal(data.pathDecodeTrend[6]?.fullyDecoded, data.pathHashes.fullyDecodedMultibyte24h);
  assert.ok(data.pathDecodeTrend.every(r => r.fullyDecoded <= r.multibyte));
  assert.ok(data.signalSummary.rssiSamples24h <= data.summary.totalPackets24h);
});
