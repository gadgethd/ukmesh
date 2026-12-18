import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { boundary, unitedKingdom } from '../contracts/ukBoundary.generated.js';
import { countryRings } from './internationalAreas.generated.js';
import { countryFromLatLon, candidateEnvelopes } from './international.js';

test('the Home and Statistics boundary preserves every original GBR coordinate', () => {
  const data = JSON.parse(readFileSync(new URL('../../../rf-coverage/boundaries/uk-operational-v1.geojson', import.meta.url), 'utf8'));
  const uk = data.features.find(({ properties }: { properties: { adm0_a3: string } }) => properties.adm0_a3 === 'GBR');
  assert.equal(uk.properties.operational_boundary_version, 'uk-operational-v1');
  assert.equal(unitedKingdom.polygons.length, 57);
  for (const [i, { ring }] of unitedKingdom.polygons.entries()) {
    assert.deepEqual(ring, uk.geometry.coordinates[i][0].slice(0, -1).flat());
    assert.equal(unitedKingdom.contains(ring[1], ring[0]), true);
  }
});

test('Home and international classification agree at each of the nine audit points', () => {
  for (const [place, lat, lon, domestic, country] of [
    ['Belfast', 54.6, -5.93, true, null],
    ['Dublin', 53.35, -6.26, false, 'Ireland'],
    ['Cork', 51.9, -8.47, false, 'Ireland'],
    ['Western Ireland', 53.27, -9.05, false, 'Ireland'],
    ['French coast', 50.95, 1.85, false, 'France'],
    ['Edinburgh', 55.95, -3.19, true, null],
    ['Orkney', 58.98, -2.96, true, null],
    ['Shetland', 60.8, -0.85, true, null],
    ['London', 51.5, -0.1, true, null],
    ['Isle of Man', 54.15, -4.5, false, null],
    ['Jersey', 49.19, -2.1, false, null],
    ['Guernsey', 49.46, -2.54, false, null],
    ['Unmonitored', -33.87, 151.21, false, null],
  ] as const) {
    assert.equal(unitedKingdom.contains(lat, lon), domestic, place);
    assert.equal(countryFromLatLon(lat, lon), country, place);
  }
});

test('coastal allowance ends at 250 m, while both land borders remain exact', () => {
  // Measure due south of the Galway segment, using its metric normal, so
  // one metre either side of the limit has predictable eligibility.
  const a = [-9.042226, 53.273342], b = [-9.077056, 53.263983];
  const lat = (a[1] + b[1]) / 2, lon = (a[0] + b[0]) / 2;
  const xScale = 111_195 * Math.cos(lat * Math.PI / 180);
  const x = (b[0] - a[0]) * xScale, y = (b[1] - a[1]) * 111_195;
  const offshore = (metres: number) => countryFromLatLon(
    lat + x * metres / Math.hypot(x, y) / 111_195,
    lon - y * metres / Math.hypot(x, y) / xScale,
  );
  assert.equal(offshore(249), 'Ireland');
  assert.equal(offshore(251), null);
  assert.equal(countryFromLatLon(50.72, -1.88), null, 'the English Channel is not France');
  assert.equal(countryFromLatLon(54.984965, -7.413119), 'Ireland');
  assert.equal(countryFromLatLon(54.984965, -7.413109), null, 'shared boundary vertex stays domestic');
  assert.equal(countryFromLatLon(54.984965, -7.413099), null);
  assert.equal(countryFromLatLon(47.59, 7.6125), 'Germany');
  assert.equal(countryFromLatLon(47.59, 7.6126), null, 'Switzerland remains outside even metres from Germany');
});

test('all twelve monitored countries resolve and enclaves remain outside', () => {
  for (const [name, lat, lon] of [
    ['Ireland', 53.35, -6.26], ['Netherlands', 52.37, 4.9], ['Belgium', 50.85, 4.35],
    ['Germany', 52.52, 13.405], ['Denmark', 55.68, 12.57], ['France', 48.85, 2.35],
    ['Spain', 40.42, -3.7], ['Italy', 41.9, 12.5], ['Sweden', 59.33, 18.07],
    ['Norway', 59.91, 10.75], ['Finland', 60.17, 24.94], ['Poland', 52.23, 21.01],
    [null, 43.94, 12.45], [null, 47.37, 8.55], [null, 49.61, 6.13],
  ] as const) assert.equal(countryFromLatLon(lat, lon), name, String(name));
});

test('the SQL prefilter retains every monitored vertex with room for a coastal allowance', () => {
  for (const [country, pieces] of Object.entries(countryRings)) {
    for (const { ring } of boundary(pieces.map(([points]) => points)).polygons) {
      for (let i = 0; i < ring.length; i += 2) {
        const lat = ring[i + 1], lon = ring[i];
        assert.ok(candidateEnvelopes.some(([south, north, west, east]) =>
          lat >= south + .01 && lat <= north - .01 && lon >= west + .01 && lon <= east - .01), country);
      }
    }
  }
});
