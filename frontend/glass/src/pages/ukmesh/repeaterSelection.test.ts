import assert from 'node:assert/strict';
import test from 'node:test';
import { byBookmark, byLastHeard, resolveRecord } from './publicDirectory.js';
import { summarizeOpenMeteo, weatherSourceTime } from './siteConditions.js';

test('only a bare directory can choose the most recent public repeater', () => {
  assert.equal(resolveRecord(new URLSearchParams()), byLastHeard[0]);
  for (const [id, site] of byBookmark) {
    assert.equal(resolveRecord(new URLSearchParams({ record: String(id) })), site);
  }
  for (const query of [
    'record', 'record=', 'record=+', 'record=%2B3', 'record=-1', 'record=03', 'record=0x3',
    'record=3.0', 'record=3e0', 'record=3%0A', 'record=3&record=3', 'record=3&record=4',
    'record=0&node=xyz', 'record=NaN', 'record=346', 'record=999999', 'record=9007199254740992',
    'node=', 'q=unknown', 'directory=1',
  ]) {
    assert.equal(resolveRecord(new URLSearchParams(query)), undefined, query);
  }
});

test('forecast windows are independent, preserve zero and exclude the preceding hour', () => {
  const time = Array.from({ length: 25 }, (_, hour) => new Date(Date.UTC(2026, 11, 18, hour)).toISOString());
  const current = { time: '2026-12-18T00:15', wind_speed_10m: 16.09344 };
  const values = [99, ...Array(24).fill(0)];
  const read = (precipitation: unknown[], gust: unknown[]) => summarizeOpenMeteo({
    current, hourly: { time, precipitation, wind_gusts_10m: gust },
  });
  const complete = read(values, values);
  assert.equal(complete.precipitationNext24hMm, 0);
  assert.equal(complete.maxGustNext24hKmh, 0);
  assert.match(weatherSourceTime(complete.observedAt), /18 Dec 2026.*00:15 UTC/);
  assert.match(weatherSourceTime(null), /unavailable/);
  for (const gap of [[], values.slice(0, -1), [...values.slice(0, -1), null], [99, -999, ...values.slice(2)]]) {
    assert.equal(read(gap, values).precipitationNext24hMm, null);
    assert.equal(read(gap, values).maxGustNext24hKmh, 0);
    assert.equal(read(values, gap).precipitationNext24hMm, 0);
    assert.equal(read(values, gap).maxGustNext24hKmh, null);
    assert.equal(read(gap, gap).windKmh, current.wind_speed_10m);
  }
});
