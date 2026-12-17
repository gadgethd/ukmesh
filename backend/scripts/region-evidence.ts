// Private local pipe for the offline archive builder. Never output packet contents.
import { readFileSync } from 'node:fs';
import { regionProbeNamesWithEnv } from '../src/regions/regionNames.js';
import { publicRegionProbe } from '../src/regions/scopeDecode.js';
import { regionFootprints } from '../src/regions/footprints.js';
import { BRIDGE_MIN_REGIONS, meetsMemberShare } from '../src/regions/memberShare.js';
import type { RegionSummaryDto } from '../src/api/routes/regions.js';

const input = JSON.parse(readFileSync(0, 'utf8'));
if (process.argv[2] === 'labels') {
  const lookup = publicRegionProbe(regionProbeNamesWithEnv(process.env.MESHCORE_REGION_NAMES));
  const rows: [number, string, number][] = input;
  process.stdout.write(JSON.stringify(rows.map(args => lookup(...args))));
} else if (process.argv[2] === 'footprints') {
  const rows: { name: string, total: number, cells: [number, number, number][] }[] = input;
  const usage = new Map<string, number>();
  const regions: RegionSummaryDto[] = rows.map(({ name, total, cells }) => {
    const members = cells.filter(([, , n]) => meetsMemberShare(n, total) && n >= 3)
      .map(([lat, lon, packets]) => {
        const nodeId = lat + '_' + lon;
        usage.set(nodeId, (usage.get(nodeId) ?? 0) + 1);
        return { nodeId, lat, lon, name: null, role: 2, packets, isBridge: false };
      });
    return {
      name, packetsTotal: total, members, memberCount: members.length,
      repeaterMemberCount: members.length, confidence: 'confirmed', firstSeen: null, lastSeen: null,
    };
  });
  for (const region of regions) {
    for (const member of region.members) member.isBridge = usage.get(member.nodeId)! >= BRIDGE_MIN_REGIONS;
  }
  const shapes = regionFootprints(regions);
  for (const region of regions) region.footprint = shapes.get(region.name) ?? [];
  process.stdout.write(JSON.stringify(regions));
} else throw Error('Expected labels or footprints');
