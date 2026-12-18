import test from 'node:test';
import assert from 'node:assert/strict';
import { loadCompleteNodeSnapshot } from './publicSnapshot.js';

const snapshot = '2026-12-18T09:30:00.000Z';
const complete = { complete: true, returned: 1, rowLimit: 1000, nextCursor: null, snapshot };
const first = { nodes: [{ node_id: 'one' }], page: { ...complete, complete: false, nextCursor: 'second' } };
const load = (overview = true) => loadCompleteNodeSnapshot(new AbortController().signal, 'test', undefined, overview);

test('a confirmed empty map stays empty, including a single page with no cursor metadata', async t => {
  const pages = [
    { nodes: [], page: { ...complete, returned: 0 } },
    { nodes: [], page: { complete: true } },
  ];
  t.mock.method(globalThis, 'fetch', async () => Response.json(pages.shift()));
  assert.deepEqual(await load(), []);
  assert.deepEqual(await load(false), []);
});

test('a malformed map or conflicting row count is not a successful zero or partial count', async t => {
  const invalid = [
    null, {}, { nodes: [] }, { nodes: [], page: { complete: 'false' } },
    { nodes: [], page: complete }, { nodes: [], page: { ...complete, returned: '0' } },
    { nodes: first.nodes, page: { ...complete, returned: 0 } },
    { nodes: first.nodes, page: { ...complete, rowLimit: 0 } },
    { nodes: first.nodes, page: { ...complete, nextCursor: 'unexpected' } },
    { nodes: first.nodes, page: { complete: false, nextCursor: 'missing-snapshot' } },
    { nodes: first.nodes, page: { ...first.page, nextCursor: '' } },
    ...[null, {}, { node_id: 1 }, { node_id: '' }, { node_id: '   ' }].map(bad => ({
      nodes: [...first.nodes, bad], page: { ...complete, returned: 2 },
    })),
  ];
  let response: unknown;
  t.mock.method(globalThis, 'fetch', async () => Response.json(response));
  for (response of invalid) await assert.rejects(load(), /invalid page/);
});

test('short partial pages continue with the same snapshot and cursor until confirmed complete', async t => {
  const pages = [first, { nodes: [{ node_id: 'two' }], page: complete }];
  const calls: URLSearchParams[] = [];
  t.mock.method(globalThis, 'fetch', async (input: string) => {
    calls.push(new URL(input, 'https://example.test').searchParams);
    return Response.json(pages.shift());
  });
  const nodes = await load(false);
  assert.deepEqual(nodes.map(node => node.public_key), ['one', 'two']);
  assert.equal(calls.length, 2);
  assert.equal(calls[0].has('cursor'), false);
  assert.equal(calls[1].get('cursor'), 'second');
  assert.equal(calls[1].get('snapshot'), snapshot);
});

test('a later malformed page, snapshot change or cursor loop invalidates the entire refresh', async t => {
  const pages: unknown[] = [];
  t.mock.method(globalThis, 'fetch', async () => Response.json(pages.shift()));
  pages.push(first, { nodes: [{}], page: complete });
  await assert.rejects(load(), /invalid page/);
  pages.push(first, { nodes: first.nodes, page: { ...complete, snapshot: '2026-12-18T09:31:00.000Z' } });
  await assert.rejects(load(), /snapshot changed/);
  pages.push(first, first);
  await assert.rejects(load(), /forward cursor/);
});
