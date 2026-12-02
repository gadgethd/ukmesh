import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeInitialStateColumns, encodeInitialStateColumns, type InitialState } from '../contracts/initialStateColumns.generated.js';
import { serializeColumnInitialState, serializeLegacyInitialState } from './initialStateWire.js';

test('ranked link seed yields space to complete required state, UTF-8 and cursor', () => {
  const base: InitialState = {type:'initial_state', ts:1, data:{nodes:[{name:'😀"\\'}],
    packets:[{n:1}],messages:[{text:'hi'}],viable_links:[{a:1},{a:2}]}};
  const wire = serializeLegacyInitialState(base, '12', 10000)!;
  const length = Buffer.byteLength(wire);
  assert.deepEqual(JSON.parse(wire), {...base,cursor:'12'});
  assert.equal(serializeLegacyInitialState(base, '12', length),wire);
  const shorter = serializeLegacyInitialState(base, '12', length - 1)!;
  assert.deepEqual(JSON.parse(shorter).data,{...base.data, viable_links:[{a:1}]});
  const minimum = serializeLegacyInitialState({...base, data:{...base.data,viable_links:[]}}, '12', length)!;
  assert.equal(serializeLegacyInitialState(base,'12',Buffer.byteLength(minimum)),minimum);
  assert.equal(serializeLegacyInitialState(base,'12',Buffer.byteLength(minimum)-1),null);
  assert.equal(base.data.viable_links.length,2);
});

test('compact bootstrap keeps required rows and fits an ordered link prefix at exact UTF-8 boundaries', async () => {
  const state: InitialState = {
    type: 'initial_state', ts: 23,
    data: {
      nodes: [{name: '😀', seen: new Date(1000), missing: undefined}, {}],
      packets: [{value: Infinity}], messages: [{text: 'quote " and newline\n'}],
      viable_links: [{a: 1}, {b: 'é'}, {a: 3}],
    },
  };
  const signal = new AbortController().signal;
  for (const cursor of [undefined, '9007199254740993']) {
    let previous: string | undefined;
    for (let take = 0; take <= state.data.viable_links.length; take++) {
      const subset = {...state, data: {...state.data, viable_links: state.data.viable_links.slice(0, take)}};
      const expected = JSON.parse(JSON.stringify({...encodeInitialStateColumns(subset), cursor}));
      const bytes = Buffer.byteLength(JSON.stringify(expected));
      const actual = await serializeColumnInitialState(state, cursor, bytes, signal);
      assert.ok(actual);
      assert.equal(Buffer.byteLength(actual), bytes);
      assert.deepEqual(JSON.parse(actual), expected);
      assert.deepEqual(decodeInitialStateColumns(JSON.parse(actual)), decodeInitialStateColumns(expected));
      assert.equal(await serializeColumnInitialState(state, cursor, bytes - 1, signal), previous ?? null);
      previous = actual;
    }
  }
  await assert.rejects(serializeColumnInitialState(state, '0', 4096, AbortSignal.abort()), {name: 'AbortError'});
});
