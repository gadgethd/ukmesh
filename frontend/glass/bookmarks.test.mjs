import assert from 'node:assert/strict';
import test from 'node:test';
import { prepareBookmarks } from './bookmarks.mjs';

test('archive updates keep bookmark gaps and reject stale or ambiguous links', () => {
  const sites = [{id: 3, name: 'Hill'}, {id: 0, name: 'Moor'}];
  const recent = [{index: 3, name: 'Hill'}];
  assert.deepEqual(prepareBookmarks(sites, [], recent).map(site => site.id), [3,0]);
  assert.throws(() => prepareBookmarks(sites.slice(1), [], recent), /activity/);
  assert.throws(() => prepareBookmarks(sites, [{id: 0, name:'Other'}], []), /repeated/);
  assert.throws(() => prepareBookmarks([{name:'Moor'}], [], []), /stable/);
  assert.throws(() => prepareBookmarks(sites, [], [{index:0, name:'Hill'}]), /activity/);
});
