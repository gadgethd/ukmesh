import archive from './repeater-paths.json';

// Each packet hash contributes at most once to a pair. A path appearing in
// both directions for the same packet is excluded from both direction counts.
const observations = archive.edges.map(([a, b, total, forward, reverse]) => ({
  source: String(a), target: String(b), observations: total,
  strongObservations: total, pathLossDb: null, lastObserved: '2026-11-10',
  forward, reverse, reciprocal: Math.min(forward, reverse) >= 4,
}));

function graph(links: typeof observations) {
  const nodes = archive.nodes.map((node, i) => ({ ...node, nodeId: String(i), degree: 0, observations: 0 }));
  const adjacency = nodes.map(() => new Map<number, number>());
  const directions = nodes.map(() => new Map<number, number>());
  for (const link of links) {
    const a = Number(link.source), b = Number(link.target);
    directions[a].set(b, link.forward);
    directions[b].set(a, link.reverse);
    for (const [from, to] of [[a,b], [b,a]]) {
      adjacency[from].set(to, link.observations);
      nodes[from].degree++;
      nodes[from].observations += link.observations;
    }
  }

  // Recompute articulation points for each evidence threshold. Removing an
  // edge can both split a component and change which repeaters are bridges.
  const bridges = new Set<string>();
  const seen = new Map<number, number>();
  function visit(id: number, parent = -1): number {
    const order = seen.size;
    seen.set(id, order);
    let earliest = order, branches = 0;
    for (const peer of adjacency[id].keys()) {
      if (peer === parent) continue;
      if (seen.has(peer)) earliest = Math.min(earliest, seen.get(peer)!);
      else {
        branches++;
        const low = visit(peer, id);
        earliest = Math.min(earliest, low);
        if (parent !== -1 && low >= order) bridges.add(String(id));
      }
    }
    if (parent === -1 && branches > 1) bridges.add(String(id));
    return earliest;
  }
  nodes.forEach((_, i) => { if (!seen.has(i)) visit(i); });
  const hubs = nodes.filter(n => n.degree).sort((a,b) => b.degree-a.degree || b.observations-a.observations);
  const bridgeLinks = links.filter(edge => bridges.has(edge.source) || bridges.has(edge.target));
  const connected = new Set(bridgeLinks.flatMap(edge => [edge.source, edge.target]));
  return {
    nodes, links, adjacency, directions, bridges, hubs,
    onlyBridges: hubs.filter(n => bridges.has(n.nodeId)),
    bridgeNetwork: { nodes: hubs.filter(site => connected.has(site.nodeId)), links: bridgeLinks },
  };
}

export const observed = graph(observations);
export const reciprocal = graph(observations.filter(link => link.reciprocal));
export const { nodes, links, adjacency, bridges } = observed;
