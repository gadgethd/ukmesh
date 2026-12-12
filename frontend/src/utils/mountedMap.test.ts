import assert from 'node:assert/strict';
import test from 'node:test';
import { mountedMap } from './mountedMap.js';

test('CoreScope keeps the selected repeater and viewport in embedded and full views', () => {
  const node = 'a'.repeat(64);
  const query = '?map=50.2,-3,13&node=' + node + '&unrelated=unused';
  for (const suffix of ['', '?embed=1&lat=54']) {
    const result = mountedMap('/tools/corescope/#/live' + suffix, query, '#region=LHR');
    const params = new URLSearchParams(result.split('?')[1]);
    assert.equal(params.get('node'), node);
    assert.equal(params.get('region'), 'LHR');
    assert.equal(params.get('lat'), '50.2');
    assert.equal(params.get('lon'), '-3');
    assert.equal(params.get('zoom'), '13');
    assert.equal(params.has('unrelated'), false);
    assert.equal(params.has('embed'), !!suffix);
  }
});
test('invalid positions retain the UK view', () => {
  const source = '/tools/corescope/#/live?embed=1&lat=54';
  assert.equal(mountedMap(source, '?map=98,,12&node=bad'), source);
});
