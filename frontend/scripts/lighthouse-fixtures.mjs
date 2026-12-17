// CI exercises populated views using invented data. The owned sample-stack
// benchmark separately measures real origin work, transfer and provider behavior.
const at = '2026-11-12T00:00:00.000Z';
const members = Array.from({ length: 24 }, (_, i) => ({
  nodeId: `${'A'.repeat(62)}${i.toString(16).padStart(2, '0')}`,
  name: `Invented relay ${i + 1}`, role: 2, lat: 52 + i * 0.065,
  lon: -3 + (i % 5) * 0.2, packets: 100 + i, isBridge: false,
}));
const messages = Array.from({ length: 50 }, (_, i) => ({
  time: new Date(Date.parse(at) - i * 1000).toISOString(), packet_hash: `CI${i.toString(16).padStart(14, '0')}`,
  packet_type: 5, rx_node_id: members[0].nodeId, src_node_id: members[1].nodeId,
  summary: `[Public] Invented relay: Synthetic CI message ${i + 1}`,
  payload: { decrypted: { sender: 'Invented relay', message: `Synthetic CI message ${i + 1}` } },
  hop_count: 1, path_hashes: ['AA'], path_hash_size_bytes: 1, network: 'ukmesh',
}));
export const basemapStyle = { version: 8, glyphs: 'https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf',
  sources: { openmaptiles: { type: 'vector', tiles: ['https://tiles.openfreemap.org/ci/{z}/{x}/{y}.pbf'] } },
  layers: [{ id: 'background', type: 'background', paint: { 'background-color': '#080d14' } }] };

const fixtureTime = '2026-07-18T12:00:00Z';
const decodedNodes = [
  { ord: 1, node_id: 'A'.repeat(64), name: 'Fixture A', lat: 54.5, lon: 0 },
  { ord: 2, node_id: 'B'.repeat(64), name: 'Fixture B', lat: 54.6, lon: 0.1 },
];
export const chartFixture = {
  snapshot: { status: 'complete', generatedAt: fixtureTime, scope: 'ukmesh', visibilityGeneration: 1 },
  summary: { totalPackets24h: 12, totalPackets7d: 12, uniqueRadios24h: 2, peakHour: null, peakHourCount: 0 },
  packetsPerHour: [{ hour: '2026-07-18 12:00', count: 12 }],
  packetsPerDay: [{ day: '2026-07-18', count: 12 }],
  radiosPerHour: [], radiosPerDay: [], packetTypes: [], channelTraffic: [], hopDistribution: [],
  prefixCollisions: [], routeTypes: [], transportCodes: [], pathDecodeTrend: [],
  pathHashes: {
    last24hHops: { one_byte: 0, two_byte: 2, three_byte: 0 },
    multibytePackets24h: 1, fullyDecodedMultibyte24h: 1,
    latestMultibyteAt: fixtureTime, latestMultibyteHash: 'fixture-hash',
    latestFullyDecodedAt: fixtureTime, latestFullyDecodedHash: 'fixture-hash', latestFullyDecodedHops: 2,
    latestFullyDecodedPath: null, latestFullyDecodedNodes: decodedNodes,
    longestFullyDecodedAt: null, longestFullyDecodedHash: null, longestFullyDecodedHops: null,
    longestFullyDecodedPath: null, longestFullyDecodedNodes: [],
  },
  observerDiversity: { averageObserversPerPacket: 1, maxObserversPerPacket: 1,
    totalPackets24h: 12, singleObserverPackets24h: 12, singleObserverPct24h: 100 },
  observerRegions: [{ iata: 'TST', observers: 2, packets24h: 12, packets7d: 12,
    series: [{ day: '2026-07-18', count: 12 }] }],
  signalSummary: { avgRssi: null, medianRssi: null, avgSnr: null, medianSnr: null, rssiSamples24h: 0, snrSamples24h: 0 },
};

export function publicFixture(path, query = new URLSearchParams()) {
  const recent = () => messages.map((row, index) => ({ ...row, time: new Date(Date.now() - index * 1000).toISOString() }));
  switch (path) {
    case '/beacon/readyz': return { version: 1, generation: 1, registryVersion: 'a'.repeat(64) };
    case '/beacon/api/v1/regions':
    case '/beacon/api/v1/iatas':
    case '/beacon/api/v1/scopes': return [];
    case '/beacon/api/v1/packets': return {
      items: recent().map((row, index) => ({
        packetHash: index.toString(16).padStart(16, 'a'), payloadType: 5, payloadTypeName: 'GRP_TXT',
        routeType: 1, routeTypeName: 'FLOOD', firstHeardAt: Date.parse(row.time), lastHeardAt: Date.parse(row.time),
        observationCount: 1, summary: row.summary,
        latestObserver: { id: 'fixture', displayName: 'Invented observer', iata: 'TST',
          pathLength: { raw: '01', hashSize: 1, hopCount: 1 }, pathBytes: 'aa' },
      })),
      hasMore: false, nextCursor: null,
    };
    case '/api/telemetry/web-vitals': return { ok: true };
    case '/api/runtime-config': return { version: 1, packetArcs: false, heatmap: false, regionScoping: true,
      privacyGeneration: 1, refreshAfterSeconds: 30 };
    case '/api/owner/session': return { ok: false };
    case '/api/spam/messages/status': return { ongoing: false, activeIncidents: 0, totalIncidents: 0,
      messagesLast24h: 0, observersInvolved: 0, lastIncidentAt: null, updatedAt: at };
    case '/api/feed/regions': return { network: 'ukmesh', observer: null, visibilityGeneration: 1, regions: ['LHR'] };
    case '/api/stats/charts': return chartFixture;
    case '/api/stats/observers/live': return { generatedAt: fixtureTime, windowMinutes: 15, visibilityGeneration: 1,
      regions: [{ iata: 'TST', activeObservers: 2, lastPacketAt: fixtureTime }] };
    case '/api/stats': return { totalNodes: 24, packetsDay: 120, nodesDay: 12, longestHop: 4, internationalNodes: 0 };
    case '/api/regions/summary': return { generatedAt: at, windowDays: 92, regions: [{ name: 'synthetic-region',
      packetsTotal: 1000, memberCount: 24, repeaterMemberCount: 24, confidence: 'confirmed', firstSeen: at,
      lastSeen: at, members }] };
    case '/api/regions/repeaters': return { generatedAt: at, windowDays: 92, repeaters: members.map(member => ({
      ...member, status: 'green', evidence: 'scoped', scopedPackets: 100, unscopedPackets7d: 10,
      regions: { 'synthetic-region': 100 } })) };
    case '/api/regions/unattributed': return { generatedAt: at, windowDays: 92, clusters: [], totals: { clusters: 0, packets: 0, nodes: 0 } };
    case '/api/rf-validation': return { methodology: 'Invented CI evidence',
      summary: { evaluated: 0, matches: 0, mismatches: 0, observedUnexpected: 0, operatorOverrides: 0, weakModelEvidence: 0 },
      mismatches: [] };
    case '/api/nodes/map': return { nodes: members.map(member => ({ node_id: member.nodeId, name: member.name,
      lat: member.lat, lon: member.lon, role: 2, is_online: true, last_seen: at })),
      page: { complete: true, nextCursor: null, snapshot: at } };
    case '/api/packets/recent': return recent().slice(0, Number(query.get('limit')) || 50);
    case '/api/messages/recent': return recent();
    case '/api/tags/recent': return [];
    case '/api/observer-activity': return [];
    case '/api/companion-activity': return [];
    default: return undefined;
  }
}
