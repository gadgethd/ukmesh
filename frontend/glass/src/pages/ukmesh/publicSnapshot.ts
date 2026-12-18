import type { MeshNode } from '../../types/domain.js';
import { fetchJson } from '../../utils/api.js';
type PublicMapPage = {
  nodes: MeshNode[];
  page: {
    snapshot?: string;
    nextCursor?: string | null;
    complete: boolean;
    returned?: number;
    rowLimit?: number;
  };
};
const MAP_PAGE_LIMIT = 1000;
const MAP_MAX_PAGES = 100;

// A complete single page can omit paging metadata. Never turn a broken page
// into a smaller directory (or a reported zero) by dropping invalid rows.
function validPage(value: unknown): value is PublicMapPage {
  const { nodes, page } = (value ?? {}) as Partial<PublicMapPage>;
  if (!Array.isArray(nodes) || nodes.length > MAP_PAGE_LIMIT || typeof page?.complete !== 'boolean') return false;
  const { returned, rowLimit, snapshot, complete, nextCursor } = page;
  if (returned !== undefined && returned !== nodes.length) return false;
  if (rowLimit !== undefined && (!Number.isSafeInteger(rowLimit) || rowLimit < 1 || rowLimit < nodes.length)) return false;
  if (snapshot !== undefined && (typeof snapshot !== 'string' || !snapshot.trim())) return false;
  if (!nodes.every(node => typeof node?.node_id === 'string' && node.node_id.trim().length > 0)) return false;
  if (complete) return nextCursor == null;
  return !!snapshot && nodes.length > 0 && typeof nextCursor === 'string' && nextCursor.trim().length > 0;
}

export async function loadCompleteNodeSnapshot(
  signal: AbortSignal,
  network: string,
  observer: string | undefined,
  overview = false,
): Promise<MeshNode[]> {
  const nodes = new Map<string, MeshNode>();
  let snapshot: string | null = null;
  let cursor: string | null = null;
  const seenCursors = new Set<string>();

  for (let pageNumber = 0; pageNumber < MAP_MAX_PAGES; pageNumber += 1) {
    const params = new URLSearchParams({
      network,
      fields: overview ? 'node_id,name,lat,lon,role' : 'node_id,name,lat,lon,iata,role,last_seen,is_online,hardware_model,advert_count,elevation_m',
      limit: String(MAP_PAGE_LIMIT),
    });
    if (observer) params.set('observer', observer);
    if (snapshot) params.set('snapshot', snapshot);
    if (cursor) params.set('cursor', cursor);
    const payload = await fetchJson<unknown>(
      `/api/nodes/map?${params}`,
      { signal, cache: 'no-store' },
      { timeoutMs: 20_000, maxBytes: 12 * 1024 * 1024 },
    );
    if (!validPage(payload)) {
      throw new Error('Repeater index returned an invalid page');
    }
    if (snapshot && payload.page.snapshot !== snapshot) {
      throw new Error('Repeater index snapshot changed while paging');
    }
    snapshot = payload.page.snapshot ?? null;
    for (const node of payload.nodes) {
      nodes.set(node.node_id, { ...node, public_key: node.node_id });
    }
    if (payload.page.complete) return [...nodes.values()];
    if (!payload.page.nextCursor || seenCursors.has(payload.page.nextCursor)) {
      throw new Error('Repeater index did not provide a forward cursor');
    }
    seenCursors.add(payload.page.nextCursor);
    cursor = payload.page.nextCursor;
  }
  throw new Error('Repeater index exceeded its page budget');
}
