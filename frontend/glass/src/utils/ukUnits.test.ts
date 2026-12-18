import test from 'node:test';
import assert from 'node:assert/strict';
import { radiusMiles, windMph } from './ukUnits.js';

test('wind and gusts are rounded only after conversion, preserving calm and missing readings', () => {
  assert.deepEqual([0, 13, 27, 53, 68, 100, null, undefined].map(windMph),
    [0, 8, 17, 33, 42, 62, null, undefined]);
});

test('map radius labels are in miles', () => {
  assert.equal(radiusMiles(5), '3.1 mi');
  assert.equal(radiusMiles(145), '90 mi');
});
