import test from 'node:test';
import assert from 'node:assert/strict';
import { archivedTraffic, cutoff, dayLabel, hourLabel, isOverview, shortStamp, type OverviewData } from './statsWindow.js';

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
