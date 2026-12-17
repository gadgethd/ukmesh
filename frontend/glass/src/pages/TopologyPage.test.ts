import assert from 'node:assert/strict';
import test from 'node:test';
import { buildTopologyLinksGeoJSON } from '../components/Map/topologyOverlay.js';
import { nodes, links, adjacency, bridges, observed } from './ukmesh/archivedTopology.js';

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

test('the map includes all qualifying pairs and colours weaker directional evidence grey', () => {
  const features = buildTopologyLinksGeoJSON(nodes, links, null, false).features;
  assert.equal(features.length, links.length);
  for (const [i,link] of links.entries()) {
    assert.ok(link.forward + link.reverse <= link.observations);
    const both = link.forward >= 4 && link.reverse >= 4;
    assert.equal(link.reciprocal, both);
    assert.equal(features[i].properties.color, both ? '#22d3ee' : '#8899a4');
  }
  assert.equal(observed.hubs.reduce((total, hub) => total + hub.degree, 0), 2 * links.length);
  if (process.env.UKMESH_GLASS_ARCHIVE) {
    assert.equal(links.length, 667);
    assert.equal(links.filter(link=>link.reciprocal).length, 132);
    const asymmetric = links.find(l => l.observations === 124 && Math.min(l.forward, l.reverse) === 2);
    assert.ok(asymmetric);
    assert.equal(asymmetric.reciprocal, false);
    assert.equal(buildTopologyLinksGeoJSON(nodes, [asymmetric], asymmetric.source, false)
      .features[0].properties.color, '#c3cdd3');
  }
});
