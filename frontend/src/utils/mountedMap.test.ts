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

test('browser-only repeater bookmarks keep the exact viewport inside the map fragment', () => {
  const node = 'c'.repeat(64);
  const hash = '#?' + new URLSearchParams({ node, map: '55.12345,-2.98765,13', unrelated: 'ignored' });
  for (const source of ['/tools/corescope/#/live', '/tools/corescope/#/live?embed=1&lat=54']) {
    const url = new URL(mountedMap(source, '', hash), 'https://dev.ukmesh.com');
    assert.equal(url.search, '');
    const params = new URLSearchParams(url.hash.split('?')[1]);
    assert.deepEqual(['node', 'lat', 'lon', 'zoom'].map(key => params.get(key)), [node, '55.12345', '-2.98765', '13']);
    assert.equal(params.has('unrelated'), false);
    const legacy = mountedMap(source, '?map=53,1,9', hash);
    assert.equal(legacy, mountedMap(source, '?map=53,1,9'));
    assert.equal(mountedMap(source, '', '#?map=95,1,9&node=bad'), source);
    assert.equal(mountedMap(source, '', hash + '&node=' + node), source);
    assert.equal(mountedMap(source, '', hash + '&map=1,2,3'), source);
    assert.equal(mountedMap(source, '', '#/live?' + hash.slice(2)), source);
  }
  assert.equal(mountedMap('/external', '', hash), '/external');
  assert.equal(mountedMap('/tool/#/other', '', hash), '/tool/#/other');
});
