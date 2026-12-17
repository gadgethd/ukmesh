import { strict as assert } from 'node:assert';
import test from 'node:test';
import { observedPath } from './observedPath.js';

test('only correctly framed multibyte floods are evidence of hops', () => {
  for (const route of [0, 1]) {
    assert.ok(observedPath(route, ['AABB', 'cCDd'], 2, 2));
    assert.ok(observedPath(route, ['00AABB', '00CCDD'], 2, 3));
    assert.ok(observedPath(route, Array(32).fill('00AA'), 32, 2));
    assert.ok(!observedPath(route, Array(22).fill('00AABB'), 22, 3));
    assert.ok(!observedPath(route, ['AA'], 1, 1));
    assert.ok(!observedPath(route, ['AAFF', 'AABBCC'], 2, 3));
    assert.ok(!observedPath(route, ['zzzz'], 1, 2));
    assert.ok(!observedPath(route, ['AAFF'], 2, 2));
    assert.ok(!observedPath(route, [], 0, 3));
    assert.ok(!observedPath(route, ['AABBCCDD'], 1, 4));
  }
  for (const route of [2, 3, null, undefined, 4]) {
    assert.ok(!observedPath(route, ['00AABB', '00CCDD'], 2, 3));
  }
});
