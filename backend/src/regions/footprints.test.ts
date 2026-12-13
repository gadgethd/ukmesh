import test from 'node:test';
import assert from 'node:assert/strict';
import { regionFootprints, type Footprint } from './footprints.js';
import type { RegionSummaryDto } from '../api/routes/regions.js';

function region(name: string, sites: number[][], packetsTotal = 10000): RegionSummaryDto {
  const members = sites.map(([lat, lon], i) => ({
    lat: lat!, lon: lon!, name: null, nodeId: String(i), isBridge: true, role: 2, packets: Math.floor(packetsTotal * 0.75),
  }));
  return { name, members, packetsTotal, memberCount: members.length, repeaterMemberCount: members.length,
    confidence: 'confirmed', firstSeen: null, lastSeen: null };
}

function inside(area: Footprint, lat: number, lon: number) {
  return area.some(polygon => {
    let hit = false;
    for (const ring of polygon) {
      assert.deepEqual(ring[0], ring[ring.length - 1]);
      for (let i = 1; i < ring.length; i++) {
        const [a, b] = ring[i-1], [c, d] = ring[i];
        if ((b > lat) !== (d > lat) && lon < a + (lat - b) * (c - a) / (d - b)) hit = !hit;
      }
    }
    return hit;
  });
}

const north = [[54.48,-1.5],[54.62,-1.5],[54.98,-1.5],[55.24,-1.5],[55.35,-1.75]];
const south = [[51.45,-1.1],[51.6,-1.2],[51.5,-1.4]];

test('collinear and shared relays can support an area, without a hard-coded polygon', () => {
  const areas = regionFootprints([region('eng-ne', north), region('empty', [])]);
  const area = areas.get('eng-ne')!;
  assert.ok(inside(area, 54.22, -1.42));
  assert.ok(inside(area, 55.38, -1.78));
  assert.ok(!inside(area, 55, -0.5)); // North Sea
  assert.ok(!inside(area, 54.9, -2.95));
  assert.deepEqual(areas.get('empty'), []);
  assert.deepEqual(regionFootprints([region('eng-ne', [])]).get('eng-ne'), []);
  assert.deepEqual(regionFootprints([region('eng-ne', south)]).get('eng-ne'),
    regionFootprints([region('new', south)]).get('new'));
});

test('a new scope moves with its evidence and cannot span a distant outlier', () => {
  const a = regionFootprints([region('new', [...north, south[0]])]).get('new')!;
  const b = regionFootprints([region('new', south)]).get('new')!;
  assert.ok(inside(a, 54.8, -1.5));
  assert.ok(!inside(a, 51.5, -1.2));
  assert.ok(inside(b, 51.5, -1.2));
  assert.ok(!inside(b, 54.8, -1.5));
});

test('nearby scopes can share land independently of input order and admin channels', () => {
  const a = region('a', north), b = region('b', north.map(([y,x]) => [y,x-0.85]));
  const both = regionFootprints([a,b]);
  const extra = regionFootprints([b,a,region('a-admin', north)]);
  assert.deepEqual(both.get('a'), extra.get('a'));
  assert.deepEqual(both.get('b'), extra.get('b'));
  assert.ok(both.get('a')!.length && both.get('b')!.length && extra.get('a-admin')!.length);
  assert.ok(inside(both.get('a')!, 54.8, -1.92));
  assert.ok(inside(both.get('b')!, 54.8, -1.92));
  assert.ok(!inside(both.get('b')!, 54.8, -1.25));
});

test('sparse, duplicate, low-traffic and invalid locations cannot inflate the map', () => {
  for (const sample of [region('bad', [[54,-1],[54,-1],[54,-1],[NaN,0]]), region('bad', north, 3)]) {
    assert.deepEqual(regionFootprints([sample]).get('bad') ?? [], []);
  }
  const small = regionFootprints([region('new', north, 10)]).get('new')!;
  assert.ok(!inside(small, 54.2, -1.45));
});

test('nearby radios across grid boundaries cannot corroborate their own site', () => {
  const sites = [[54.009,-1.501],[54.011,-1.499],[54.009,-1.499],[54.011,-1.501],[55.1,-1.7]];
  assert.deepEqual(regionFootprints([region('local', sites)]).get('local'), []);
});

test('equally supported scopes can coincide while weak distant traffic stays out', () => {
  const weak = region('weak', south);
  for (const member of weak.members) member.packets = 1000;
  const areas = regionFootprints([region('first', south), region('second', south), weak]);
  assert.ok(inside(areas.get('first')!, 51.5, -1.2));
  assert.deepEqual(areas.get('second'), areas.get('first'));
  assert.deepEqual(areas.get('weak'), []);
});
