import assert from 'node:assert/strict';
import test from 'node:test';
import {
  clearSiteConditionsCache, loadSiteConditions, openMeteoUrl, summarizeOpenMeteo,
} from './siteConditions.js';

const payload = {
  current: {
    time: '2026-12-13T23:00',
    temperature_2m: 7.2, apparent_temperature: 4.8, relative_humidity_2m: 81,
    surface_pressure: 1002.4, wind_speed_10m: 18.5, wind_gusts_10m: 41.0,
    cloud_cover: 92, precipitation: 0.4,
  },
  hourly: {
    time: [
      '2026-12-13T20:00', '2026-12-13T21:00', '2026-12-13T22:00', '2026-12-13T23:00',
      '2026-12-14T00:00', '2026-12-14T01:00', '2026-12-14T02:00',
    ],
    precipitation: [0, 0, 0.1, 0.4, 1.2, 0.8, 0],
    wind_gusts_10m: [20, 22, 25, 41, 55, 48, 30],
    pressure_msl: [1005.4, 1004.9, 1003.6, 1002.4, 1001.8, 1001.2, 1000.9],
  },
  daily: { time: ['2026-12-13', '2026-12-14'], temperature_2m_max: [9.1, 8.4], temperature_2m_min: [3.2, 2.9] },
};

test('the URL asks for the fields the panel shows, in UTC', () => {
  const url = new URL(openMeteoUrl(54.97825, -1.61778));
  assert.equal(url.origin + url.pathname, 'https://api.open-meteo.com/v1/forecast');
  assert.equal(url.searchParams.get('timezone'), 'UTC');
  assert.match(url.searchParams.get('current') ?? '', /surface_pressure/);
  assert.match(url.searchParams.get('hourly') ?? '', /pressure_msl/);
  assert.equal(url.searchParams.get('forecast_days'), '2');
});

test('the summary reads current values, a 24-hour window and a pressure trend', () => {
  const conditions = summarizeOpenMeteo(payload);
  assert.equal(conditions.temperatureC, 7.2);
  assert.equal(conditions.feelsLikeC, 4.8);
  assert.equal(conditions.humidityPct, 81);
  assert.equal(conditions.pressureHpa, 1002.4);
  // 1002.4 now vs 1005.4 three hours earlier.
  assert.equal(conditions.pressureTrendHpa, -3);
  assert.equal(conditions.maxGustNext24hKmh, 55);
  assert.equal(conditions.rainNext24hMm, 2.4);
  assert.equal(conditions.todayHighC, 9.1);
  assert.equal(conditions.todayLowC, 3.2);
});

test('missing sections degrade to nulls instead of NaN', () => {
  const conditions = summarizeOpenMeteo({});
  assert.equal(conditions.temperatureC, null);
  assert.equal(conditions.pressureHpa, null);
  assert.equal(conditions.pressureTrendHpa, null);
  assert.equal(conditions.maxGustNext24hKmh, null);
  assert.equal(conditions.rainNext24hMm, null);
  assert.equal(conditions.todayHighC, null);
});

test('a short pressure history yields no trend rather than a bogus one', () => {
  const conditions = summarizeOpenMeteo({
    current: { time: '2026-12-13T01:00', surface_pressure: 1010 },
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
