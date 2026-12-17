import assert from 'node:assert/strict';
import test from 'node:test';
import { coastline, rings } from './coastline.js';
import { inUnitedKingdom, locatorViewBox, project } from './locator.js';
import density from './density.json';

test('every UK polygon fits the locator regardless of the distribution of repeaters', () => {
  const [left, top, width, height] = locatorViewBox;
  assert.equal(rings.length, 57);
  assert.equal(coastline.split('Z').length - 1, rings.length);
  for (const ring of rings) {
    assert.ok(ring.length >= 6);
    for (let i = 0; i < ring.length; i += 2) {
      assert.ok(ring[i] > left && ring[i] < left + width);
      assert.ok(ring[i + 1] > top && ring[i + 1] < top + height);
    }
  }
});

test('the locator includes UK nations, Highlands, Hebrides, Orkney and Shetland', () => {
  for (const [lat, lon] of [
    [51.5, -.1], [51.48, -3.18], [55.95, -3.19], [54.6, -5.93], [55, -7.32],
    [57.47, -4.22], [58.21, -6.39], [58.98, -2.96], [60.154, -1.145], [60.8, -.85],
  ]) assert.ok(inUnitedKingdom(lat, lon), [lat, lon].join(', '));
});

test('the land border excludes Republic sites, and dependencies and mainland Europe stay off the map', () => {
  for (const [lat, lon] of [
    [53.35, -6.26], [51.9, -8.47], [55, -7.5], [55.3, -7.3],
    [54.15, -4.5], [49.19, -2.1], [49.46, -2.54], [50.95, 1.85],
  ]) assert.equal(inUnitedKingdom(lat, lon), false, [lat, lon].join(', '));
});

test('published cells use the same grid as live repeaters, with no duplicate centres or Republic sites', () => {
  const centres = new Set<string>();
  const [left, top, width, height] = locatorViewBox;
  for (const [y, x, count] of density) {
    const lat = y / 10, lon = x * .15;
    const [cx, cy] = project(lat, lon);
    assert.ok(cx > left && cx < left + width && cy > top && cy < top + height);
    assert.ok(Number.isSafeInteger(count) && count > 0);
    // Published cells are already rounded and some coastal centres lie offshore.
    // Review cells on the island of Ireland before accepting future archives.
    if (lon < -5.4 && lat >= 51.3 && lat <= 55.5) assert.ok(inUnitedKingdom(lat, lon));
    centres.add(y + ',' + x);
  }
  assert.equal(centres.size, density.length);
});

test('example repeaters share 0.15 degree longitude cells', { skip: !!process.env.UKMESH_GLASS_ARCHIVE }, () => {
  assert.equal(density.length, 12);
  assert.deepEqual(density.slice(0, 3), [[530, -13, 2], [530, -12, 1], [530, -11, 1]]);
});
