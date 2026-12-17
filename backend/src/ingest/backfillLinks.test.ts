import assert from 'node:assert/strict';
import test from 'node:test';
import type { DatabaseQueryFn } from '../db/contracts.js';
import { backfillHistoricalLinks } from './backfillLinks.js';

const valid = {
  packet_hash: 'A', rx_node_id: '01', src_node_id: null,
  raw_hex: '0D42AABBCCDDDEADBEEF', route_type: 1,
  path_hashes: ['AABB', 'CCDD'], path_hash_size_bytes: 2,
};

function page(rows: typeof valid[]): DatabaseQueryFn {
  return async <T>() => ({ rows: rows as unknown as T[] });
}

test('backfill verifies the recorded path, route and width against wire bytes before admission', async () => {
  const admitted: string[] = [];
  await backfillHistoricalLinks((_hash, rx) => { admitted.push(rx); }, {
    query: page([
      valid,
      { ...valid, rx_node_id: '02', path_hashes: ['AABB', 'FFFF'] },
      { ...valid, rx_node_id: '03', path_hashes: [] },
      { ...valid, rx_node_id: '04', route_type: 0 },
      { ...valid, rx_node_id: '05', path_hash_size_bytes: 3 },
      { ...valid, rx_node_id: '06', raw_hex: '0E42AABBCCDDDEADBEEF', route_type: 2 },
    ]),
  });
  assert.deepEqual(admitted, ['01']);
});

test('a rejected queue admission stops the rebuild', async () => {
  await assert.rejects(backfillHistoricalLinks(async () => {
    throw Error('queue unavailable');
  }, { query: page([valid]) }), /queue unavailable/);
});
