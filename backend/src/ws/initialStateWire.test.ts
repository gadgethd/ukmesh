import assert from 'node:assert/strict';
import test from 'node:test';
import type { InitialState } from '../contracts/initialStateColumns.generated.js';
import { serializeLegacyInitialState } from './initialStateWire.js';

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
