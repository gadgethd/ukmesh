import assert from 'node:assert/strict';
import test from 'node:test';
import type { MeshNode } from '../../hooks/useNodes.js';
import { buildNodeGeoJSON, collapseAllStaleCells } from './geojsonBuilders.js';

const now = Date.UTC(2026, 9, 27);
const day = 86_400_000;
const eyrie = { name: 'eyrie', lat: 54.840099, lon: -1.815026 };
const pulse = { name: 'MeshCore_Pulse_V2', lat: 54.749389, lon: -1.626029 };

function node(id: number, site = eyrie, ageDays = 20): MeshNode {
  return {
    ...site,
    node_id: id.toString(16).padStart(64, '0'),
    last_seen: new Date(now - ageDays * day).toISOString(),
    is_online: false,
  };
}

function markers(nodes: MeshNode[]) {
  return buildNodeGeoJSON(new Map(nodes.map((n) => [n.node_id, n])), new Map(),
    true, new Set(), new Set(), false, null, null, now).features;
}

for (const [site, size] of [[eyrie, 113], [pulse, 21]] as const) {
  test(`the marker builder emits all ${size} stale ${site.name} keys and collapse removes the cell`, () => {
    const points = markers(Array.from({ length: size }, (_, i) => node(i, site)));
    assert.equal(points.length, size);
    assert.ok(points.every((point) => point.properties.is_stale));
    assert.deepEqual(collapseAllStaleCells(points), []);
  });
}

test('mixed rounded cell keeps the freshest and preserves a neighbouring stale singleton', () => {
  const points = markers([node(1), node(2), node(3, eyrie, 14),
    node(4, { ...eyrie, lat: eyrie.lat + 0.0000004 }, 1),
    node(5, { ...eyrie, lat: eyrie.lat + 0.000001 })]);
  const snapshot = structuredClone(points);
  assert.deepEqual(collapseAllStaleCells(points), [points[3], points[4]]);
  assert.deepEqual(points, snapshot);
});

test('equally fresh markers keep the lowest key regardless of order', () => {
  const points = markers([node(9, pulse, 2), node(8, pulse, 2)]);
  assert.deepEqual(collapseAllStaleCells(points), [points[1]]);
  assert.deepEqual(collapseAllStaleCells(points.reverse()), [points[0]]);
});

test('masked and filtered markers do not participate in public stacks', () => {
  const points = markers([node(1), node(2), node(3)]);
  points[1].properties.is_prohibited = true;
  points[2].properties.visible = false;
  assert.deepEqual(collapseAllStaleCells(points), points);
});
