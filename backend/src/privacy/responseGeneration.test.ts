import assert from 'node:assert/strict';
import test from 'node:test';
import { FIXED_PREPARED_STATEMENTS } from '../db/preparedStatements.js';
import { PUBLIC_RESPONSE_GENERATION_SQL, readPublicResponseGeneration } from './responseGeneration.js';

test('a prepared visibility read observes revocation and the next materialized generation', async () => {
  let rows = [{ generation: '1' }];
  let calls = 0;
  const read = () => readPublicResponseGeneration(async (sql, params, signal, name) => {
    calls++;
    assert.equal(sql, PUBLIC_RESPONSE_GENERATION_SQL);
    assert.equal(name, FIXED_PREPARED_STATEMENTS.publicResponseGeneration);
    assert.equal(params, undefined);
    assert.equal(signal, undefined);
    return { rows };
  });
  assert.equal(await read(), 1);
  rows = [];
  await assert.rejects(read(), /PUBLIC_VISIBILITY_GENERATION_UNAVAILABLE/);
  rows = [{ generation: '2' }];
  assert.equal(await read(), 2);
  assert.equal(calls, 3);
});
