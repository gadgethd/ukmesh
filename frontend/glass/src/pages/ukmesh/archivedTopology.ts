import archive from './repeater-paths.json';

export const archiveDate = '2026-11-10';
export const minimumPackets = 4;
export const minimumEachWay = 4;

function qualifiesBothWays(out: number, incoming: number) {
  return Math.min(out, incoming) >= minimumEachWay;
}

// A row number can change after a withdrawal. Use a short FNV-1a checksum of
// fields already in the public map, scoped to this one dated sample.
function publicSlug({ name, lat, lon }: typeof archive.nodes[number]) {
  const text = JSON.stringify([name, lat, lon]);
  let hash = 0x811c9dc5;
  for (let i = 0; i < text.length; i++) hash = Math.imul(hash ^ text.charCodeAt(i), 0x01000193);
  return `${archiveDate}-r${(hash >>> 0).toString(16).padStart(8, '0')}`;
}

export function buildTopology(sample: typeof archive) {
  const nodes = sample.nodes.map((node, i) => ({ ...node, nodeId: String(i), degree: 0, reciprocalLinks: 0, observations: 0 }));
  const links = sample.edges.filter(([, , total]) => total >= minimumPackets).map(([a, b, total, forward, reverse]) => {
    if (![a, b, total, forward, reverse].every(n => Number.isSafeInteger(n) && n >= 0)
      || forward + reverse > total || a === b || !nodes[a] || !nodes[b]) {
      throw new Error('Invalid archived repeater pair');
    }
    const reciprocal = qualifiesBothWays(forward, reverse);
    return {
      source: String(a), target: String(b), observations: total, forward, reverse, reciprocal,
      strongObservations: reciprocal ? total : 0, pathLossDb: null, lastObserved: archiveDate,
    };
  });
  const adjacency = nodes.map(() => new Map<number, number>());
  const directions = nodes.map(() => new Map<number, number>());
  for (const link of links) {
    const a = Number(link.source), b = Number(link.target);
    if (adjacency[a].has(b)) throw new Error('Duplicate archived repeater pair');
    directions[a].set(b, link.forward);
    directions[b].set(a, link.reverse);
    for (const [from, to] of [[a,b], [b,a]]) {
      adjacency[from].set(to, link.observations);
      nodes[from].degree++;
      if (link.reciprocal) nodes[from].reciprocalLinks++;
      nodes[from].observations += link.observations;
    }
  }

  // relay_archive.py counts packet hashes in the union exactly once. A hash
  // observed in both directions contributes to neither exclusive count.
  function pairEvidence(from: string, to: string) {
    const a = Number(from), b = Number(to);
    if (nodes[a]?.nodeId !== from || nodes[b]?.nodeId !== to) return null;
    const total = adjacency[a].get(b);
    if (total === undefined) return null;
    const out = directions[a].get(b)!;
    const incoming = directions[b].get(a)!;
    return { total, out, incoming, ambiguous: total - out - incoming, reciprocal: qualifiesBothWays(out, incoming) };
  }

  // Cut vertices in the undirected sample use every eligible map pair,
  // including grey links. Keep this independent of the current selection.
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
  const bySlug = new Map<string, string | null>();
  for (const node of hubs) {
    const slug = publicSlug(node);
    // Never silently choose one radio when two public records collide.
    bySlug.set(slug, bySlug.has(slug) ? null : node.nodeId);
  }
  function repeaterId(slug: string | null) {
    return slug ? bySlug.get(slug) ?? null : null;
  }
  function repeaterSlug(id: string) {
    const node = nodes[Number(id)];
    if (node?.nodeId !== id) return '';
    const slug = publicSlug(node);
    return repeaterId(slug) === id ? slug : '';
  }
  return {
    nodes, links, adjacency, bridges, hubs, pairEvidence, repeaterId, repeaterSlug,
    onlyBridges: hubs.filter(n => bridges.has(n.nodeId)),
  };
}

export const observed = buildTopology(archive);
export const { nodes, links, adjacency, bridges, pairEvidence, repeaterId, repeaterSlug } = observed;
