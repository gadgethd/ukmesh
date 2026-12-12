import { setImmediate as checkpoint } from 'node:timers/promises';
import type { PrivatePrefixCache } from '../privacy/privatePrefixCache.js';

type RecentViableLink = {
  last_observed: string;
  observed_count: number;
  multibyte_observed_count: number;
};

/** Select a stable, most-recent viable-link snapshot without mutating the
 * shared full cache used by other callers. Live link_update frames continue
 * filling and refreshing the client-side map after this bounded seed. */
export function selectInitialViableLinks<T extends RecentViableLink>(
  links: readonly T[],
  limit: number,
): T[] {
  if (!Number.isSafeInteger(limit) || limit < 1) throw new Error('INVALID_VIABLE_LINK_LIMIT');
  return links
    .map((link, index) => ({ link, index, observedAt: Date.parse(link.last_observed) }))
    .sort((left, right) => (
      (Number.isFinite(right.observedAt) ? right.observedAt : Number.NEGATIVE_INFINITY)
        - (Number.isFinite(left.observedAt) ? left.observedAt : Number.NEGATIVE_INFINITY)
      || right.link.multibyte_observed_count - left.link.multibyte_observed_count
      || right.link.observed_count - left.link.observed_count
      || left.index - right.index
    ))
    .slice(0, limit)
    .map(({ link }) => link);
}

/** A topology link has only its two endpoints. Reuse their decisions within
 * this one policy snapshot while large graph reads yield to live delivery. */
export async function publicInitialViableLinks<T extends { node_a_id: string; node_b_id: string }>(
  links: readonly T[], policy: PrivatePrefixCache, signal: AbortSignal,
): Promise<T[]> {
  const decisions = new Map<string, boolean>();
  const visible = (nodeId: string) => {
    let allowed = decisions.get(nodeId);
    if (allowed === undefined) {
      allowed = ['ukmesh', 'test'].every(network => policy.classify({
        network, rxNodeId: nodeId, srcNodeId: null, pathHashes: null, pathHashSizeBytes: null,
      }).visibilityOk);
      decisions.set(nodeId, allowed);
    }
    return allowed;
  };
  signal.throwIfAborted();
  const result: T[] = [];
  let started = performance.now();
  for (const link of links) {
    if (visible(link.node_a_id) && visible(link.node_b_id)) result.push(link);
    if (performance.now() - started >= 4) {
      await checkpoint(undefined, { signal });
      started = performance.now();
    }
  }
  return result;
}
