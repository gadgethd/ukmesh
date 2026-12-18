import { regions, roleOptions, statusOptions, type AreaRole, type AreaStatus } from './archivedRegions.js';

export type RegionFilters = {
  region: string;
  role: AreaRole;
  status: AreaStatus;
  shapes: boolean;
  points: boolean;
};

export const defaultRegionFilters: RegionFilters = {
  region: '', role: 'members', status: 'all', shapes: true, points: true,
};

export function regionFilters(params: URLSearchParams, changes: Partial<RegionFilters> = {}) {
  const requested = params.get('region');
  const role = params.get('areas');
  const status = params.get('traffic');
  const layers = params.get('layers');
  const next: RegionFilters = {
    region: regions.find(row => row.name === requested)?.name ?? '',
    role: role && Object.prototype.hasOwnProperty.call(roleOptions, role) ? role as AreaRole : 'members',
    status: status && Object.prototype.hasOwnProperty.call(statusOptions, status) ? status as AreaStatus : 'all',
    shapes: layers !== 'points' && layers !== 'none',
    points: layers !== 'shapes' && layers !== 'none',
    ...changes,
  };
  let notice = '';
  // Other traffic can only be isolated when looking beyond named scopes.
  if (next.region && next.role === 'all') {
    next.role = 'members';
    notice = 'A single region shows only areas linked to its scope.';
  }
  if (next.role !== 'all' && next.status === 'other') {
    next.status = 'all';
    notice = 'Unscoped only requires All relay areas. Traffic reset to All traffic.';
  }
  return { filters:next, notice };
}

// Keep unrelated query fields and leave the default address as /regions.
export function regionSearch(params: URLSearchParams, filters: RegionFilters) {
  const next = new URLSearchParams(params);
  const { region, role, status, shapes, points } = filters;
  for (const key of ['region', 'areas', 'traffic', 'layers']) next.delete(key);
  if (region) next.set('region',region);
  if (role !== 'members') next.set('areas',role);
  if (status !== 'all') next.set('traffic',status);
  if (!points || !shapes) next.set('layers', points ? 'points' : shapes ? 'shapes' : 'none');
  return next;
}
