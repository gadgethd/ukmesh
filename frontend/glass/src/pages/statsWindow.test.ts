import test from 'node:test';
import assert from 'node:assert/strict';
import { archivedTraffic, cutoff, dailyHistory, dayLabel, hourLabel, isOverview, shortStamp, type OverviewData } from './statsWindow.js';
import { exampleStatistics } from './statisticsExample.js';
import { overviewReading, statisticsReading } from '../hooks/chartReadings.js';

const scope = {network:'test', privacyGeneration:2};
const end = Date.parse('2026-06-09T13:20:00Z');
const rolling: OverviewData = {
  snapshot: {
    scopeKind:'network', scope:'test', status:'complete', visibilityGeneration:2,
    generatedAt:'2026-06-09T13:21:00Z', windowEnd:new Date(end).toISOString(),
  },
  summary:{totalPackets24h:4, uniqueRadios24h:1},
  packetsPerHour: Array.from({length:25}, (_,i) => ({
    hour:new Date(Date.UTC(2026, 5, 8, 13 + i)).toISOString(),
    count:i === 0 || i === 24 ? 2 : 0,
  })),
};

test('the tab can reuse displayed chart aggregates without retaining the raw packet or observer details', () => {
  const chart = {
    ...exampleStatistics, ...rolling,
    summary:{...exampleStatistics.summary, ...rolling.summary, extra:'private'},
    packetsPerHour:rolling.packetsPerHour.map(row => ({...row, extra:'private'})),
    pathHashes:{
      ...exampleStatistics.pathHashes, latestFullyDecodedNodes:[{ name:'private' }],
      longestFullyDecodedNodes:[], latestMultibyteHash:'private',
    },
    observerDiversity:{averageObserversPerPacket:1}, observerRegions:[{iata:'private'}],
    prefixCollisions:[], transportCodes:[{label:'Local', count:1, raw:'private'}],
  };
  assert.deepEqual(overviewReading(chart,scope),rolling);
  const data = statisticsReading(chart,scope);
  assert.ok(data);
  assert.equal(JSON.stringify(data).includes('private'), false);
  assert.deepEqual(data.transportCodes, [{label:'Local', count:1}]);
  assert.deepEqual(data.pathHashes, exampleStatistics.pathHashes);
  assert.equal(statisticsReading(rolling,scope), undefined);
  assert.equal(statisticsReading(chart,{...scope,privacyGeneration:3}), undefined);
  assert.equal(overviewReading(chart,{...scope,network:'other'}), undefined);
});

test('rolling windows keep both partial hours distinct and use the published cutoff', () => {
  assert.equal(isOverview(rolling, scope), true);
  assert.equal(cutoff(rolling), end);
  assert.equal(hourLabel(rolling.packetsPerHour[0].hour, end), '8 Jun · 13:20–14:00 UTC · Partial');
  assert.equal(hourLabel(rolling.packetsPerHour[24].hour, end), '9 Jun · 13:00–13:20 UTC · Partial');
  assert.equal(hourLabel(rolling.packetsPerHour[1].hour, end), '8 Jun · 14:00–15:00 UTC');
});

test('winter, summer and repeated UK hours use UTC even across a day boundary', () => {
  assert.equal(shortStamp(Date.parse('2026-12-07T00:00:00Z')), '7 Dec · 00:00 UTC');
  assert.equal(shortStamp(Date.parse('2026-06-09T14:20:00+01:00')), '9 Jun · 13:20 UTC');
  const change = Date.parse('2026-10-25T02:00:00Z');
  assert.equal(hourLabel('2026-10-25T01:00:00+01:00', change), '25 Oct · 00:00–01:00 UTC');
  assert.equal(hourLabel('2026-10-25T01:00:00Z', change), '25 Oct · 01:00–02:00 UTC');
  assert.equal(hourLabel('2026-10-24T23:00:00Z', change), '24 Oct · 23:00–25 Oct · 00:00 UTC');
  assert.equal(dayLabel('2026-06-02T00:00:00Z', end), '2 Jun · 13:20–3 Jun · 00:00 UTC · Partial');
  assert.equal(dayLabel('2026-06-08T00:00:00Z', end), '8 Jun · 00:00–9 Jun · 00:00 UTC');
  assert.equal(dayLabel('2026-06-09T00:00:00Z', end), '9 Jun · 00:00–13:20 UTC · Partial');
});

test('short edge buckets have a visible interval even just after the hour', () => {
  const stamp = '2026-12-18T09:00:00Z';
  assert.equal(hourLabel(stamp, Date.parse(stamp) + 4000), '18 Dec · 09:00:00–09:00:04 UTC · Partial');
  assert.equal(hourLabel(stamp, Date.parse(stamp) + 3), '18 Dec · 09:00:00.000–09:00:00.003 UTC · Partial');
});

const dayRow = (day: number, count: number) => ({ day: new Date(Date.UTC(2026, 5, day)).toISOString(), count });
const sparse = {
  summary: { ...exampleStatistics.summary, ...rolling.summary, totalPackets7d: 10 },
  packetsPerHour: rolling.packetsPerHour,
  radiosPerHour: rolling.packetsPerHour.map(({ hour, count }) => ({ hour, count: count ? 1 : 0 })),
  packetsPerDay: [dayRow(2, 3), dayRow(8, 5), dayRow(9, 2)],
  radiosPerDay: [dayRow(2, 2), dayRow(8, 2), dayRow(9, 1)],
};

test('seven rolling days retain each quiet UTC date and both partial edges', () => {
  const packets = dailyHistory(sparse, end, false);
  assert.deepEqual(packets.map(row => row.count), [3, 0, 0, 0, 0, 0, 5, 2]);
  assert.equal(dayLabel(packets[0].stamp, end), '2 Jun · 13:20–3 Jun · 00:00 UTC · Partial');
  assert.equal(dayLabel(packets[3].stamp, end), '5 Jun · 00:00–6 Jun · 00:00 UTC');
  assert.equal(dayLabel(packets[7].stamp, end), '9 Jun · 00:00–13:20 UTC · Partial');
  // The same sender may appear on both dates in the final 24 hours.
  assert.deepEqual(dailyHistory(sparse, end, true).map(row => row.count), [2, 0, 0, 0, 0, 0, 2, 1]);
});

test('a midnight cutoff excludes the next day for both example metrics', () => {
  const midnight = Date.UTC(2026, 11, 8);
  for (const radio of [true, false]) {
    const data = dailyHistory(exampleStatistics, midnight, radio);
    assert.equal(data.length, 7);
    assert.equal(dayLabel(data[6].stamp, midnight), '7 Dec · 00:00–8 Dec · 00:00 UTC');
    assert.equal(data[6].count, radio ? exampleStatistics.summary.uniqueRadios24h : exampleStatistics.summary.totalPackets24h);
  }
});

test('missing or inconsistent breakdowns do not become quiet days', () => {
  for (const packetsPerDay of [
    [], [dayRow(8, 5), dayRow(9, 2)], [dayRow(8, 5), dayRow(8, 3), dayRow(9, 2)],
    [dayRow(1, 3), dayRow(8, 5), dayRow(9, 2)], [dayRow(2, 5), dayRow(8, 5)],
  ]) {
    for (const radio of [true, false]) assert.deepEqual(dailyHistory({ ...sparse, packetsPerDay }, end, radio), []);
  }
  for (const radiosPerDay of [[], [dayRow(8, 1)], [dayRow(8, 6), dayRow(9, 1)]]) {
    assert.deepEqual(dailyHistory({ ...sparse, radiosPerDay }, end, true), []);
    assert.equal(dailyHistory({ ...sparse, radiosPerDay }, end, false).length, 8);
  }
});

test('the 6–7 December archive has exactly 24 hours and reconciles to the displayed total', () => {
  assert.equal(archivedTraffic.total, 254198);
  assert.equal(archivedTraffic.rows.length, 24);
  assert.equal(archivedTraffic.end, Date.UTC(2026,11,7,6));
  const full = {
    ...rolling, snapshot:{...rolling.snapshot, generatedAt:new Date(archivedTraffic.end).toISOString(), windowEnd:new Date(archivedTraffic.end).toISOString()},
    summary:{...rolling.summary, totalPackets24h:archivedTraffic.total}, packetsPerHour:archivedTraffic.rows,
  };
  assert.equal(isOverview(full, scope), true);
  assert.equal(hourLabel(archivedTraffic.rows[23].hour, archivedTraffic.end), '7 Dec · 05:00–06:00 UTC');
});

test('quiet network counts stay zero and a mismatched, incomplete or cross-scope response is never accepted', () => {
  const quiet = {
    ...rolling, summary:{totalPackets24h:0, uniqueRadios24h:0},
    packetsPerHour:rolling.packetsPerHour.map(row => ({...row, count:0})),
  };
  assert.equal(isOverview(quiet, scope), true);
  assert.equal(isOverview({...quiet, packetsPerHour:[]}, scope), false);
  assert.equal(isOverview({...quiet, packetsPerHour:quiet.packetsPerHour.slice(0,24)}, scope), false);
  assert.equal(isOverview({...quiet, summary:rolling.summary}, scope), false);
  assert.equal(isOverview(quiet, {...scope, network:'other'}), false);
  assert.equal(isOverview(quiet, {...scope, privacyGeneration:3}), false);
  const old = {...quiet, snapshot:{...quiet.snapshot, windowEnd:undefined}};
  // A publication time cannot safely stand in for a missing window cutoff.
  assert.equal(isOverview(old, scope), false);
});
