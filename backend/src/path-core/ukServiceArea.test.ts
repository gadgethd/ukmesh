import assert from 'node:assert/strict';
import test from 'node:test';
import { indexCandidatesByHash, type CandidateNodeEvidence } from './decoder.js';
import { isInServiceArea, isInServiceAreaExact } from './ukServiceArea.js';

const INSIDE: Array<[string, number, number]> = [
  ['Stornoway', 58.209, -6.387],
  ['Belfast', 54.597, -5.93],
  ['Derry', 54.996, -7.308],
  ['Enniskillen', 54.344, -7.637],
  ['Lerwick', 60.155, -1.145],
  ['Kirkwall', 58.981, -2.96],
  ['London', 51.507, -0.128],
  ['Newbiggin repeater', 55.1836, -1.5098],
  ['Selsey repeater', 50.7249, -0.7919],
  ['Brixham Berry Head repeater', 50.3995, -3.4841],
  ['Sheppey repeater', 51.4446, 0.7412],
  ['Isle of Man', 54.236, -4.548],
  ['Jersey', 49.214, -2.131],
  ['Guernsey', 49.456, -2.582],
  // Ireland is part of the mesh: Scottish↔Irish routes hop through these on 9–77 km links.
  ['Dublin', 53.35, -6.26],
  ['Cork', 51.897, -8.474],
  ['Cooley Point', 53.981, -6.141],
  ['Mayo repeater (NOC-PYMC-JLO)', 53.863, -9.278],
  ['Slieve Rushen', 54.1546, -7.6281],
];

const OUTSIDE: Array<[string, number, number]> = [
  ['Paris', 48.857, 2.352],
  ['Amsterdam', 52.37, 4.895],
  ['Fecamp', 49.753, 0.361],
  ['Emmerich', 51.836, 6.252],
  ['Copenhagen', 55.676, 12.568],
  ['Brest', 48.39, -4.486],
];

test('service area includes UK coastal repeaters the unbuffered coastline rejects', () => {
  for (const [name, lat, lon] of INSIDE) {
    assert.equal(isInServiceArea(lat, lon), true, `${name} (${lat},${lon}) must be inside`);
  }
});

test('service area excludes continental repeaters', () => {
  for (const [name, lat, lon] of OUTSIDE) {
    assert.equal(isInServiceArea(lat, lon), false, `${name} (${lat},${lon}) must be outside`);
  }
});

test('non-finite input is not in the service area', () => {
  assert.equal(isInServiceArea(Number.NaN, 0), false);
  assert.equal(isInServiceArea(0, Number.POSITIVE_INFINITY), false);
});

test('grid agrees with the exact polygon across the whole bounding box', () => {
  let checked = 0;
  for (let lat = 49; lat <= 61; lat += 0.1) {
    for (let lon = -9; lon <= 3; lon += 0.1) {
      assert.equal(
        isInServiceArea(lat, lon),
        isInServiceAreaExact(lat, lon),
        `mismatch at ${lat.toFixed(2)},${lon.toFixed(2)}`,
      );
      checked += 1;
    }
  }
  assert.ok(checked > 10_000, `expected a dense sweep, checked ${checked}`);
});

test('candidate index drops continental repeaters and keeps coastal and Irish ones', () => {
  const candidates: CandidateNodeEvidence[] = [
    { nodeId: 'A1B2C3D4', name: 'Newbiggin', lat: 55.1836, lon: -1.5098 },
    { nodeId: 'A1B2C3E5', name: 'Paris', lat: 48.857, lon: 2.352 },
    { nodeId: 'A1B2C3F6', name: 'Mayo', lat: 53.863, lon: -9.278 },
    { nodeId: 'A1B2C3A7', name: 'No position', lat: null, lon: null },
  ];
  const index = indexCandidatesByHash(['A1B2C3'], candidates, null);
  const resolved = index.get('A1B2C3');
  assert.equal(resolved?.length, 2);
  assert.deepEqual(
    resolved?.map((node) => node.name).sort(),
    ['Mayo', 'Newbiggin'],
  );
});

test('a full candidate pass stays within the path-resolution budget', () => {
  const points: Array<[number, number]> = [];
  for (let i = 0; i < 20_000; i += 1) {
    points.push([49 + ((i * 37) % 1200) / 100, -9 + ((i * 53) % 1200) / 100]);
  }

  // Comparative, not absolute: the suite runs test files in parallel, so a wall-clock
  // ceiling measures the machine rather than the design. Both paths pay the same load.
  const exactStarted = process.hrtime.bigint();
  for (const [lat, lon] of points) isInServiceAreaExact(lat, lon);
  const exactMs = Number(process.hrtime.bigint() - exactStarted) / 1e6;

  const gridStarted = process.hrtime.bigint();
  for (const [lat, lon] of points) isInServiceArea(lat, lon);
  const gridMs = Number(process.hrtime.bigint() - gridStarted) / 1e6;

  assert.ok(
    gridMs * 4 < exactMs,
    `grid pass ${gridMs.toFixed(1)} ms is not at least 4x faster than exact ${exactMs.toFixed(1)} ms`,
  );
  assert.ok(gridMs < 250, `20,000 candidates took ${gridMs.toFixed(1)} ms`);
});
