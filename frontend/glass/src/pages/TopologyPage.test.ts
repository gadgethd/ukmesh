import assert from 'node:assert/strict';
import test from 'node:test';
import { buildTopologyLinksGeoJSON } from '../components/Map/topologyOverlay.js';
import {
  nodes, links, adjacency, observed, archiveDate, buildTopology, pairEvidence, repeaterId, repeaterSlug,
} from './ukmesh/archivedTopology.js';
import archive from './ukmesh/repeater-paths.json';

function radios(count: number) {
  return Array.from({ length: count }, (_, i) => ({ name: `Relay ${i}`, lat: 51 + i / 20, lon: -1 }));
}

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
  for (const node of nodes) {
    const peers = links.filter(link => link.source === node.nodeId || link.target === node.nodeId);
    assert.equal(node.degree, peers.length);
    assert.equal(node.reciprocalLinks, peers.filter(link => link.reciprocal).length);
  }
});

// Independent reachability check. Remove a radio and walk from a neighbour
// to see whether the other neighbours can still be reached.
function checkCutPoints(graph: typeof observed) {
  for (const [id, peers] of graph.adjacency.entries()) {
    const first = peers.keys().next().value;
    const visited = new Set<number>(first === undefined ? [] : [first]);
    for (const start of visited) {
      for (const neighbour of graph.adjacency[start].keys()) if (neighbour !== id) visited.add(neighbour);
    }
    const separatesPeers = [...peers.keys()].some(peer => !visited.has(peer));
    assert.equal(graph.bridges.has(String(id)), separatesPeers);
  }
}

function compareSamples(sample: typeof archive) {
  const original = buildTopology(sample);
  // Sensitivity analysis belongs only in tests. There is a single displayed graph.
  const stricter = buildTopology({ nodes: sample.nodes, edges: sample.edges.filter(edge => edge[2] >= 5) });
  checkCutPoints(original);
  checkCutPoints(stricter);
  const kept = [...original.bridges].filter(id => stricter.bridges.has(id)).length;
  assert.deepEqual({
    original: original.bridges.size, stricter: stricter.bridges.size,
    kept, lost: original.bridges.size - kept, added: stricter.bridges.size - kept,
  }, { original: 76, stricter: 70, kept: 60, lost: 16, added: 10 });
  return stricter;
}

test('removing lightly observed pairs can both remove and introduce cut points', () => {
  // An unsupported end of a chain vanishes. Opening a separate ring creates
  // a new path with ten interior cut points. All pairs here are grey.
  const chain = Array.from({ length: 77 }, (_, i) => [i, i + 1, i < 16 ? 4 : 5, 4, 0]);
  const ring = Array.from({ length: 11 }, (_, i) => [78 + i, 79 + i, 5, 5, 0]);
  compareSamples({ nodes: radios(90), edges: [...chain, ...ring, [89, 78, 4, 4, 0]] });
});

test('the four-packet total and each-way thresholds are independent of ambiguous direction', () => {
  const graph = buildTopology({ nodes: radios(5), edges: [
    [0, 1, 3, 3, 0], [0, 2, 4, 0, 0], [3, 0, 8, 3, 4], [0, 4, 8, 4, 4],
  ] });
  assert.equal(graph.links.length, 3);
  assert.equal(graph.pairEvidence('0', '1'), null);
  assert.equal(graph.pairEvidence('0', '0'), null);
  assert.equal(graph.pairEvidence('', '3'), null);
  assert.equal(graph.pairEvidence('0', '99'), null);
  assert.deepEqual(graph.pairEvidence('0', '2'), { out: 0, incoming: 0, ambiguous: 4, total: 4, reciprocal: false });
  assert.deepEqual(graph.pairEvidence('0', '3'), { out: 4, incoming: 3, ambiguous: 1, total: 8, reciprocal: false });
  assert.deepEqual(graph.pairEvidence('3', '0'), { out: 3, incoming: 4, ambiguous: 1, total: 8, reciprocal: false });
  assert.deepEqual(graph.pairEvidence('0', '4'), { out: 4, incoming: 4, ambiguous: 0, total: 8, reciprocal: true });
  assert.throws(() => buildTopology({ nodes: radios(2), edges: [[0, 1, 7, 4, 4]] }), /Invalid archived/);
  assert.throws(() => buildTopology({ nodes: radios(2), edges: [[0, 1, 4, 4, 0], [1, 0, 4, 0, 4]] }), /Duplicate/);
  checkCutPoints(graph);
});

test('the map includes all qualifying pairs and colours weaker directional evidence grey', () => {
  const features = buildTopologyLinksGeoJSON(nodes, links, null, false).features;
  assert.equal(features.length, links.length);
  for (const [i,link] of links.entries()) {
    assert.ok(link.forward + link.reverse <= link.observations);
    const both = link.forward >= 4 && link.reverse >= 4;
    assert.equal(link.reciprocal, both);
    assert.equal(features[i].properties.color, both ? '#22d3ee' : '#8899a4');
    const fromSource = pairEvidence(link.source, link.target);
    const fromTarget = pairEvidence(link.target, link.source);
    assert.ok(fromSource && fromTarget);
    assert.equal(fromSource.out, link.forward);
    assert.equal(fromSource.incoming, link.reverse);
    assert.equal(fromSource.ambiguous + fromSource.out + fromSource.incoming, link.observations);
    assert.equal(fromSource.reciprocal, both);
    assert.deepEqual(fromTarget, { ...fromSource, out: link.reverse, incoming: link.forward });
  }
  assert.equal(observed.hubs.reduce((total, hub) => total + hub.degree, 0), 2 * links.length);
  checkCutPoints(observed);
});

test('archive bookmarks survive reordering without revealing a radio key or resolving withdrawn rows', () => {
  for (const radio of observed.hubs) {
    const slug = repeaterSlug(radio.nodeId);
    assert.match(slug, /^2026-11-10-r[0-9a-f]{8}$/);
    assert.equal(repeaterId(slug), radio.nodeId);
  }
  const slug = repeaterSlug(observed.hubs[0].nodeId);
  for (const bad of [null, '', '0', slug.toUpperCase(), slug + ' ', slug.replace(archiveDate, '2026-11-11')]) {
    assert.equal(repeaterId(bad), null);
  }
  const sites = radios(3);
  const edges = [[0, 1, 5, 5, 0]];
  const first = buildTopology({ nodes: sites, edges });
  const bookmark = first.repeaterSlug('0');
  assert.equal(first.repeaterSlug('2'), '');
  assert.equal(buildTopology({ nodes: [sites[1], sites[0]], edges }).repeaterId(bookmark), '1');
  assert.equal(buildTopology({ nodes: [sites[1], sites[2]], edges }).repeaterId(bookmark), null);
  assert.equal(buildTopology({ nodes: sites, edges: [] }).repeaterId(bookmark), null);
  const duplicate = buildTopology({ nodes: [sites[0], sites[0]], edges });
  assert.equal(duplicate.repeaterId(bookmark), null);
  assert.equal(duplicate.repeaterSlug('0'), '');
});

if (process.env.UKMESH_GLASS_ARCHIVE) {
  test('10 November directional evidence, SYPUG-1 to Quarry and sample sensitivity', () => {
    assert.equal(links.length, 667);
    assert.equal(observed.hubs.length, 342);
    assert.equal(links.filter(link => link.reciprocal).length, 132);
    assert.equal(links.filter(link => !link.reciprocal && link.forward && link.reverse).length, 144);
    assert.equal(links.reduce((sum, link) => sum + link.observations - link.forward - link.reverse, 0), 1);
    const sypug = nodes.find(node => node.name === 'SYPUG-1 Repeater');
    const quarry = nodes.find(node => node.name === 'M4RTIN QUARRYPEATER');
    assert.ok(sypug && quarry);
    assert.equal(sypug.degree, 26);
    assert.deepEqual(pairEvidence(sypug.nodeId, quarry.nodeId),
      { out: 122, incoming: 2, total: 124, ambiguous: 0, reciprocal: false });
    const line = buildTopologyLinksGeoJSON(nodes, links, sypug.nodeId, false).features.find(({ properties }) =>
      [properties.source, properties.target].includes(sypug.nodeId)
      && [properties.source, properties.target].includes(quarry.nodeId));
    assert.equal(line?.properties.color, '#c3cdd3');
    const stricter = compareSamples(archive);
    assert.equal(stricter.links.length, 580);
    assert.equal(stricter.hubs.length, 298);
  });
}
