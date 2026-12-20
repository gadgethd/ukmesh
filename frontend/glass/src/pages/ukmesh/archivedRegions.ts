import type {RegionRepeater, RegionSummary} from '../../features/regions/model.js';
import snapshot from './region-snapshot.json';
import traffic from './relay-areas.json';

// Public 0.05° cells. Only repeaters meeting the same 10% share as the
// main regional map contributed to the named footprints. No station IDs.
export const regions: RegionSummary[] = snapshot.filter(row => row.packetsTotal >= 4).map(row => ({
  ...row, confidence: 'confirmed', memberCount: row.members.length, repeaterMemberCount: row.members.length,
  // The archive only draws an outline if the evidence builder supplied one.
  firstSeen: null, lastSeen: null, footprint: (row.footprint ?? []) as RegionSummary['footprint'],
  members: row.members.map(member => ({...member, name: null})),
}));

export const cells = new Map<string,RegionRepeater>();
for (const row of traffic) {
  const [lat,lon,scoped,unscoped] = row as [number,number,number,number];
  const nodeId = lat+'_'+lon;
  cells.set(nodeId,{
    nodeId, name:'Relay area '+(cells.size+1), role:2, lat, lon,
    status:scoped?'green':'red', evidence:scoped?'scoped':'unscoped-only',
    regions:{}, scopedPackets:scoped, unscopedPackets7d:unscoped,
  });
}
for (const region of regions) {
  for (const member of region.members) {
    const cell = cells.get(member.nodeId);
    if (cell) cell.regions[region.name] = member.packets;
  }
}
export const roleOptions = {
  members: 'Named scopes',
  shared: 'Shared across scopes',
  all: 'All relay areas',
};
export const statusOptions = {
  all: 'All traffic',
  scoped: 'Scoped only',
  both: 'Mixed traffic',
  other: 'Unscoped only',
};
export type AreaRole = keyof typeof roleOptions;
export type AreaStatus = keyof typeof statusOptions;

export function filterAreas(region: string | undefined, role: AreaRole, status: AreaStatus) {
  return [...cells.values()].filter(area=>{
    if (region && !area.regions[region]) return false;
    const count = Object.keys(area.regions).length;
    if (role === 'members' && !count) return false;
    if (role === 'shared' && count < 2) return false;
    if (status === 'scoped') return area.scopedPackets > 0 && !area.unscopedPackets7d;
    if (status === 'both') return area.scopedPackets > 0 && area.unscopedPackets7d > 0;
    if (status === 'other') return !area.scopedPackets;
    return true;
  });
}

// The archive assigns a packet to a single unambiguous named scope. Several
// relay areas may have forwarded it, so never sum their counts for the total.
export const namedPackets = regions.reduce((sum, region) => sum + region.packetsTotal, 0);
const namedAreas = filterAreas(undefined, 'members', 'all').length;
const sharedAreas = filterAreas(undefined, 'shared', 'all').length;
export const overlap = { namedAreas, sharedAreas };

export function scopeEvidence(region: RegionSummary | undefined, role: AreaRole, status: AreaStatus) {
  return {
    packets: region?.packetsTotal ?? namedPackets,
    areaTotal: region?.members.length ?? (role === 'all' ? cells.size : namedAreas),
    areas: filterAreas(region?.name, role, status),
  };
}
