import assert from 'node:assert/strict';
import test from 'node:test';
import { nodes, links, adjacency, bridges } from './ukmesh/archivedTopology.js';

test('the archive contains rounded public relays and distinct supported links', () => {
  assert.ok(nodes.length > 0);
  assert.ok(links.length > 0);
  for (const node of nodes) {
    assert.doesNotMatch(node.name, /🚫|observer|replay|archive|estimate|private|mqtt|hidden|[a-f0-9]{12,}/i);
    assert.equal(node.lon, Math.round(node.lon*20)/20);
    assert.equal(node.lat, Math.round(node.lat*20)/20);
  }
  const pairs = new Set<string>();
  for (const link of links) {
    assert.ok(link.observations >= 4);
    assert.notEqual(link.source,link.target);
    assert.equal(adjacency[Number(link.target)].get(Number(link.source)),link.observations);
    pairs.add([link.source,link.target].sort().join(':'));
  }
  assert.equal(pairs.size,links.length);
});

test('bridge markers match disconnected neighbour groups in the dated sample', () => {
  for (const [id, peers] of adjacency.entries()) {
    const visited = new Set<number>([peers.keys().next().value!]);
    for (const start of visited) {
      for (const neighbour of adjacency[start].keys()) if (neighbour!==id) visited.add(neighbour);
    }
    const separatesPeers = [...peers.keys()].some(peer=>!visited.has(peer));
    assert.equal(bridges.has(String(id)), separatesPeers);
  }
});
