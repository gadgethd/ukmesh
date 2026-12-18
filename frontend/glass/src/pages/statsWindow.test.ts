import test from 'node:test';
import assert from 'node:assert/strict';
import { archivedTraffic, cutoff, hourLabel, isOverview, type OverviewData } from './statsWindow.js';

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
