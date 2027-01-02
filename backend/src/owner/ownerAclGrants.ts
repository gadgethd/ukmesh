import type { OwnerAclGrant } from '../mqtt/aclManager.js';

export type OwnerAuthorizationSnapshotAccount = {
  mqttUsername: string;
  isActive: boolean;
  portalOnly?: boolean;
  nodeIds: string[];
};

/**
 * Convert the owner-auth snapshot into managed ACL grants.
 *
 * Accounts with no write grants and no read grant are dropped from the
 * managed set so a revocation removes the stale stanza instead of failing
 * cutover validation (which used to block every later reconciliation).
 * Accounts explicitly allowed to stay empty and public-feed readers remain
 * managed because they still carry reviewable intent.
 */
export function buildOwnerAclGrants(
  snapshot: readonly OwnerAuthorizationSnapshotAccount[],
  publicFeedReaders: ReadonlySet<string>,
  explicitPublicFeedReaders: readonly string[],
  allowedEmptyUsers: readonly string[] = [],
): OwnerAclGrant[] {
  const explicit = new Set(explicitPublicFeedReaders);
  const allowedEmpty = new Set(allowedEmptyUsers);
  const grants: OwnerAclGrant[] = [];
  const snapshotUsernames = new Set<string>();
  for (const account of snapshot) {
    snapshotUsernames.add(account.mqttUsername);
    if (account.portalOnly) continue;
    const nodeIds = account.isActive ? account.nodeIds : [];
    const publicFeedRead = explicit.has(account.mqttUsername)
      || (account.isActive && publicFeedReaders.has(account.mqttUsername));
    if (nodeIds.length === 0 && !publicFeedRead && !allowedEmpty.has(account.mqttUsername)) continue;
    grants.push({
      mqttUsername: account.mqttUsername,
      nodeIds,
      ...(publicFeedRead ? { publicFeedRead: true } : {}),
    });
  }
  for (const mqttUsername of explicitPublicFeedReaders) {
    if (snapshotUsernames.has(mqttUsername)) continue;
    // An explicit subscriber is managed even when the public feed is
    // temporarily empty or disabled. That removes any stale broad ACL and
    // leaves the account read-only with no topic access until a node is
    // explicitly opted in and active.
    grants.push({
      mqttUsername,
      nodeIds: [],
      publicFeedRead: true,
    });
  }
  return grants;
}
