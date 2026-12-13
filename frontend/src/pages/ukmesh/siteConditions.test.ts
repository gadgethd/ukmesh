import assert from 'node:assert/strict';
import test from 'node:test';
import {
  clearSiteConditionsCache, loadSiteConditions, openMeteoUrl, parseOpenMeteoTime, summarizeOpenMeteo,
} from './siteConditions.js';

const anchor = '2026-12-13T23:00';
const pastHours = ['2026-12-13T20:00', '2026-12-13T21:00', '2026-12-13T22:00'];
const futureHours = Array.from({ length: 24 }, (_, index) => `2026-12-14T${String(index).padStart(2, '0')}:00`);
const hourlyTimes = [...pastHours, anchor, ...futureHours];

const payload = {
  current: {
    time: anchor,
    temperature_2m: 7.2, apparent_temperature: 4.8, relative_humidity_2m: 81,
    wind_speed_10m: 18.5, wind_gusts_10m: 41.0, cloud_cover: 92, precipitation: 9,
  },
  hourly: {
    time: hourlyTimes,
    // 24 future hours: 0.1 mm each, plus one 5 mm hour and one 3 mm hour = 10.4 mm.
    precipitation: [9, 9, 9, 0.4, ...Array.from({ length: 24 }, (_, index) => index === 4 ? 5 : index === 9 ? 3 : 0.1)],
    // 24 future gusts: one 55 km/h peak.
    wind_gusts_10m: [20, 22, 25, 41, ...Array.from({ length: 24 }, (_, index) => index === 6 ? 55 : 30)],
    // Mean-sea-level pressure only: current 1002.4, three hours earlier 1005.4.
    pressure_msl: [1005.4, 1004.9, 1003.6, 1002.4, ...Array.from({ length: 24 }, () => 1001)],
  },
  daily: { time: ['2026-12-13', '2026-12-14'], temperature_2m_max: [9.1, 8.4], temperature_2m_min: [3.2, 2.9] },
};

test('the URL asks for the fields the panel shows, in UTC, with a three-hour look-back', () => {
  const url = new URL(openMeteoUrl(54.97825, -1.61778));
  assert.equal(url.origin + url.pathname, 'https://api.open-meteo.com/v1/forecast');
  assert.equal(url.searchParams.get('timezone'), 'UTC');
  assert.match(url.searchParams.get('hourly') ?? '', /pressure_msl/);
  assert.doesNotMatch(url.searchParams.get('current') ?? '', /surface_pressure/);
  assert.doesNotMatch(url.searchParams.get('current') ?? '', /precipitation/);
  assert.equal(url.searchParams.get('past_hours'), '3');
  assert.equal(url.searchParams.get('forecast_days'), '2');
});

test('UTC timestamps without a suffix are parsed as UTC, not browser-local', () => {
  assert.equal(parseOpenMeteoTime('2026-12-13T23:00'), '2026-12-13T23:00:00.000Z');
  assert.equal(parseOpenMeteoTime('2026-12-13T23:00:00Z'), '2026-12-13T23:00:00.000Z');
  assert.equal(parseOpenMeteoTime(undefined), null);
});

test('pressure trend compares the same variable three hours apart', () => {
  const conditions = summarizeOpenMeteo(payload);
  assert.equal(conditions.pressureHpa, 1002.4);
  assert.equal(conditions.pressureTrendHpa, -3);
});

test('the next-24h window starts after the current hour and covers 24 entries', () => {
  const conditions = summarizeOpenMeteo(payload);
  // 22 x 0.1 + 5 + 3 = 10.2 mm, and the current hour's 0.4 mm is excluded.
  assert.equal(conditions.precipitationNext24hMm, 10.2);
  assert.equal(conditions.precipitationNowMm, 0.4);
  assert.equal(conditions.maxGustNext24hKmh, 55);
});

test('an incomplete forecast window reports no totals instead of a partial sum', () => {
  const conditions = summarizeOpenMeteo({
    ...payload,
    hourly: {
      ...payload.hourly,
      wind_gusts_10m: payload.hourly.wind_gusts_10m.slice(0, -3),
      precipitation: payload.hourly.precipitation.slice(0, -3),
    },
  });
  assert.equal(conditions.precipitationNext24hMm, null);
  assert.equal(conditions.maxGustNext24hKmh, null);
  // Current values and pressure are unaffected by the short forecast.
  assert.equal(conditions.temperatureC, 7.2);
  assert.equal(conditions.pressureTrendHpa, -3);
});

test('missing sections degrade to nulls instead of NaN', () => {
  const conditions = summarizeOpenMeteo({});
  assert.equal(conditions.observedAt, null);
  assert.equal(conditions.temperatureC, null);
  assert.equal(conditions.pressureHpa, null);
  assert.equal(conditions.pressureTrendHpa, null);
  assert.equal(conditions.maxGustNext24hKmh, null);
  assert.equal(conditions.precipitationNext24hMm, null);
  assert.equal(conditions.todayHighC, null);
});

test('a short pressure history yields no trend rather than a bogus one', () => {
  const conditions = summarizeOpenMeteo({
    current: { time: '2026-12-13T01:00' },
    hourly: { time: ['2026-12-13T01:00', '2026-12-13T02:00'], pressure_msl: [1010, 1009] },
  });
  assert.equal(conditions.pressureTrendHpa, null);
});

test('conditions are cached per rounded position and refetched after the TTL', async () => {
  clearSiteConditionsCache();
  let calls = 0;
  const fetchImpl = (async () => {
    calls += 1;
    return { ok: true, status: 200, json: async () => payload } as unknown as Response;
  }) as unknown as typeof fetch;

  assert.equal((await loadSiteConditions(54.97825, -1.61778, { fetchImpl, now: 1_000 })).temperatureC, 7.2);
  await loadSiteConditions(54.97826, -1.61779, { fetchImpl, now: 2_000 });
  assert.equal(calls, 1, 'positions within 0.001 degrees share a cache entry');
  await loadSiteConditions(54.97825, -1.61778, { fetchImpl, now: 1_000 + 15 * 60_000 + 1 });
  assert.equal(calls, 2);
  clearSiteConditionsCache();
});

test('a failed fetch throws so the panel can offer a retry', async () => {
  clearSiteConditionsCache();
  const fetchImpl = (async () => ({ ok: false, status: 502, json: async () => ({}) } as unknown as Response)) as unknown as typeof fetch;
  await assert.rejects(() => loadSiteConditions(51.5, -0.1, { fetchImpl }), /Open-Meteo returned 502/);
});

test('a missing or unmatched model time leaves hourly figures empty rather than guessing', () => {
  const conditions = summarizeOpenMeteo({
    ...payload,
    current: { temperature_2m: 7.2 },
  });
  assert.equal(conditions.observedAt, null);
  assert.equal(conditions.temperatureC, 7.2);
  assert.equal(conditions.pressureHpa, null);
  assert.equal(conditions.pressureTrendHpa, null);
  assert.equal(conditions.precipitationNowMm, null);
  assert.equal(conditions.precipitationNext24hMm, null);
  assert.equal(conditions.maxGustNext24hKmh, null);
});

test('a gap in the hourly timestamps invalidates the forecast window', () => {
  const times = [...hourlyTimes];
  const index = times.indexOf(anchor);
  times[index + 5] = '2026-12-14T09:00';
  const conditions = summarizeOpenMeteo({
    ...payload,
    hourly: { ...payload.hourly, time: times },
  });
  assert.equal(conditions.precipitationNext24hMm, null);
  assert.equal(conditions.maxGustNext24hKmh, null);
});

test('the current block precipitation is ignored in favour of the hourly row', () => {
  const conditions = summarizeOpenMeteo(payload);
  assert.equal(conditions.precipitationNowMm, 0.4);
});

test('an unmatched model time does not reuse a nearby hourly row', () => {
  const conditions = summarizeOpenMeteo({
    ...payload,
    current: { ...payload.current, time: '2026-12-13T18:00' },
  });
  assert.equal(conditions.observedAt, '2026-12-13T18:00:00.000Z');
  assert.equal(conditions.pressureHpa, null);
  assert.equal(conditions.precipitationNowMm, null);
  assert.equal(conditions.precipitationNext24hMm, null);
});

test('a malformed timestamp cannot act as the anchor', () => {
  const times = [...hourlyTimes];
  times[times.indexOf(anchor)] = '2026-12-13T23:99';
  const conditions = summarizeOpenMeteo({ ...payload, hourly: { ...payload.hourly, time: times } });
  assert.equal(conditions.pressureHpa, null);
  assert.equal(conditions.precipitationNowMm, null);
  assert.equal(conditions.precipitationNext24hMm, null);
});

test('a malformed timestamp inside the trend span drops the trend only', () => {
  const times = [...hourlyTimes];
  times[times.indexOf(anchor) - 3] = '2026-12-13T20:99';
  const conditions = summarizeOpenMeteo({ ...payload, hourly: { ...payload.hourly, time: times } });
  assert.equal(conditions.pressureTrendHpa, null);
  assert.equal(conditions.precipitationNext24hMm, 10.2);
});
