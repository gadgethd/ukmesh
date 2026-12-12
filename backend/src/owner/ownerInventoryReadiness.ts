import { parseAcl } from '../mqtt/aclManager.js';
import { validAppliedOwnerAclArtifact, type AppliedOwnerAclArtifact } from './ownerAclArtifact.js';
import {
  validateOwnerInventoryBaseline,
  verifyOwnerInventoryBaselineIntegrity,
  type OwnerAclGenerationState,
  type OwnerInventoryBaseline,
} from './ownerInventoryBaseline.js';

const PUBLIC_FEED_READ = 'topic read public/+/+/packets';
const GENERATION_MISMATCHES = new Set([
  'aclDesiredGeneration', 'aclRenderedGeneration', 'aclAppliedGeneration',
]);

/** Compare all rendered directives in their user scope, including unmanaged users. */
export function classifyRenderedOwnerAclDelta(before: string, after: string): {
  kind: 'empty' | 'public-feed-only' | 'other';
  reason: string;
} {
  const previous = parseAcl(before);
  const current = parseAcl(after);
  for (const parsed of [previous, current]) {
    if (parsed.errors.length || parsed.duplicateUsers.length
      || parsed.stanzas.some((stanza) =>
        stanza.directives.some((directive) => directive.classification === 'malformed'))) {
      return { kind: 'other', reason: 'rendered-acl-invalid' };
    }
  }
  const policyLines = (lines: string[]) => lines.map((line) => line.trim())
    .filter((line) => line && !line.startsWith('#'));
  if (JSON.stringify(policyLines(previous.preamble)) !== JSON.stringify(policyLines(current.preamble))) {
    return { kind: 'other', reason: 'non-feed-global-directive-changed' };
  }
  const previousUsers = new Map(previous.stanzas.map((stanza) => [stanza.username, stanza]));
  const currentUsers = new Map(current.stanzas.map((stanza) => [stanza.username, stanza]));
  let feedChanged = false;
  for (const username of new Set([...previousUsers.keys(), ...currentUsers.keys()])) {
    const oldStanza = previousUsers.get(username);
    const newStanza = currentUsers.get(username);
    const oldLines = oldStanza?.directives.map((directive) => directive.line) ?? [];
    const newLines = newStanza?.directives.map((directive) => directive.line) ?? [];
    const nonFeed = (lines: string[]) => lines.filter((line) => line !== PUBLIC_FEED_READ);
    if (JSON.stringify(nonFeed(oldLines)) !== JSON.stringify(nonFeed(newLines))) {
      return { kind: 'other', reason: 'non-feed-user-directive-changed' };
    }
    // A new/removed stanza is sanctioned only when it contains feed reads alone.
    if ((!oldStanza || !newStanza) && oldLines.length + newLines.length === 0) {
      return { kind: 'other', reason: 'non-feed-user-stanza-changed' };
    }
    if (oldLines.filter((line) => line === PUBLIC_FEED_READ).length
      !== newLines.filter((line) => line === PUBLIC_FEED_READ).length) feedChanged = true;
  }
  return feedChanged
    ? { kind: 'public-feed-only', reason: 'only-public-feed-read-grants-changed' }
    : { kind: 'empty', reason: 'rendered-acl-policy-unchanged' };
}

export function isOwnerAclGenerationSettled(state: OwnerAclGenerationState): boolean {
  return Boolean(state.desiredGeneration)
    && state.desiredGeneration === state.renderedGeneration
    && state.desiredGeneration === state.appliedGeneration
    && state.lastError === null;
}

export type OwnerInventoryReadinessResult = {
  ok: boolean;
  mismatches: string[];
  reason: string;
  repair?: {
    kind: 'restore-owner-acl-history';
    generation: string;
    baselineSha256: string;
    currentGeneration: string;
    reviewRequired: true;
  };
};

// Project only newly proven devices out of the inventory. All pre-existing
// grants, account counts, configured authority and other ACL rules must match.
function enrollmentDelta(baseline: OwnerInventoryBaseline, current: OwnerInventoryBaseline) {
  const known = new Set(baseline.activeGrants.map(g => g.nodeId));
  const added = current.activeGrants.filter(g => g.verificationMethod === 'device-signature' && !known.has(g.nodeId));
  if (!added.length || new Set(added.map(g => g.nodeId)).size !== added.length) return null;
  const pairs = new Set(added.map(g => g.mqttUsername + '/' + g.nodeId));
  const retained = (g: { mqttUsername: string; nodeId: string }) => !pairs.has(g.mqttUsername + '/' + g.nodeId);
  const activeGrants = current.activeGrants.filter(retained);
  const aclGrants = current.aclGrants.filter(retained);
  if (current.aclGrants.length - aclGrants.length !== added.length) return null;
  const projected = { ...current, activeGrants, aclGrants, counts: { ...current.counts,
    activeAccounts: new Set(activeGrants.map(g => g.mqttUsername)).size,
    activeGrants: current.counts.activeGrants - added.length, aclGrants: current.counts.aclGrants - added.length,
  } };
  if (validateOwnerInventoryBaseline(baseline, projected).mismatches.some(m => !GENERATION_MISMATCHES.has(m))) return null;
  return added;
}

function removeEnrollmentWrites(before: string, after: string, added: OwnerInventoryBaseline['activeGrants']) {
  const previousUsers = new Set(parseAcl(before).stanzas.map(s => s.username));
  const parsed = parseAcl(after);
  if (parsed.errors.length || parsed.duplicateUsers.length) return null;
  const expected = new Map<string, Set<string>>();
  for (const grant of added) {
    const writes = expected.get(grant.mqttUsername) ?? new Set<string>();
    for (const root of ['meshcore', 'meshcore-test']) {
      for (const suffix of ['packets', 'status', 'neighbors', 'neighbours']) {
        writes.add('topic write ' + root + '/+/' + grant.nodeId + '/' + suffix);
      }
    }
    expected.set(grant.mqttUsername, writes);
  }
  const lines = parsed.preamble.filter(line => !line.trim().startsWith('#'));
  for (const stanza of parsed.stanzas) {
    const writes = expected.get(stanza.username);
    const keep = stanza.directives.map(d => d.line).filter(line => !writes?.delete(line));
    if (writes && !previousUsers.has(stanza.username)) {
      if (keep.length) return null;
    } else lines.push('user ' + stanza.username, ...keep);
  }
  return [...expected.values()].every(writes => !writes.size) ? lines.join('\n') : null;
}

/** Proven identical/feed-only policies converge readiness; inventory exports stay strict. */
export async function validateOwnerInventoryReadiness(
  baseline: OwnerInventoryBaseline,
  current: OwnerInventoryBaseline,
  input: {
    aclContent: string;
    loadAppliedArtifact: (generation: string) => Promise<AppliedOwnerAclArtifact | null>;
  },
): Promise<OwnerInventoryReadinessResult> {
  const validation = validateOwnerInventoryBaseline(baseline, current);
  const reject = (reason: string) => ({ ...validation, reason });
  if (validation.ok) return { ...validation, reason: 'owner-baseline-current' };
  const added = enrollmentDelta(baseline, current);
  if (!added && validation.mismatches.some((name) => !GENERATION_MISMATCHES.has(name))) {
    return reject('owner-inventory-scope-changed');
  }
  if (!isOwnerAclGenerationSettled(baseline.aclState) || !isOwnerAclGenerationSettled(current.aclState)) {
    return reject('owner-acl-generation-not-settled');
  }
  const previousGeneration = baseline.aclState.appliedGeneration!;
  const currentGeneration = current.aclState.appliedGeneration!;
  let artifacts: Array<AppliedOwnerAclArtifact | null>;
  try {
    artifacts = await Promise.all([
      input.loadAppliedArtifact(previousGeneration),
      input.loadAppliedArtifact(currentGeneration),
    ]);
  } catch {
    return reject('applied-acl-artifact-unavailable');
  }
  const [persistedPrevious, latest] = artifacts;
  if (!latest) return reject('applied-acl-artifact-missing');
  if (!validAppliedOwnerAclArtifact(latest, currentGeneration)) {
    return reject('applied-acl-artifact-invalid');
  }
  if (latest.content !== input.aclContent) return reject('applied-acl-readback-mismatch');
  let previous = persistedPrevious;
  if (!previous && baseline.appliedAclArtifact) {
    try { verifyOwnerInventoryBaselineIntegrity(baseline); }
    catch { return reject('owner-baseline-evidence-invalid'); }
    previous = baseline.appliedAclArtifact;
  }
  if (!previous) return {
    ...reject('applied-acl-artifact-missing'),
    repair: {
      kind: 'restore-owner-acl-history', generation: previousGeneration,
      baselineSha256: baseline.contentSha256, currentGeneration, reviewRequired: true,
    },
  };
  if (!validAppliedOwnerAclArtifact(previous, previousGeneration)) return reject('applied-acl-artifact-invalid');
  if (previous.rendererVersion !== latest.rendererVersion) {
    return reject('owner-acl-renderer-changed');
  }
  const policy = added ? removeEnrollmentWrites(previous.content, latest.content, added) : latest.content;
  if (policy === null) return reject('enrollment-acl-mismatch');
  const delta = classifyRenderedOwnerAclDelta(previous.content, policy);
  if (delta.kind === 'other') return reject(delta.reason);
  return { ok: true, mismatches: [], reason: added ? 'device-enrollment-applied' : delta.reason };
}
