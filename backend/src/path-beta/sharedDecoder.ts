import { prefixCountKey, positionPrefixKey, corridorKey, transitionKey, positionTransitionKey, regionalPrefixKey, regionalTransitionKey, edgeKey, motifKey } from '../path-shared/priorKeys.js';
import {
  buildObserverBounds,
  decodePathWithScore,
  distanceKm,
  evaluatePhysicalHop,
  indexCandidatesByHash,
  scoreFixedPath,
  type CandidateNodeEvidence,
  type DecodedHop,
  type ObserverAnchor,
  type PathDecoderEvidence,
} from '../path-core/decoder.js';
import { pathingConfig } from '../platform/config/pathing.js';
import {
  AMBIG_DELTA,
  DIST_DECAY_KM,
  MAX_COL,
  ML_DOMINANT_THRESHOLD,
  NULL_BASELINE,
  SCORE,
  CORRIDOR_INTERPOLATION_KM,
  OBSERVER_DISTANCE_DECAY_KM,
} from '../path-shared/scoring.js';
import { nodePathHash, normalizePathHash } from '../path-hash/utils.js';
import { isInServiceArea } from '../path-core/ukServiceArea.js';
import { clamp, hasCoords, isValidMapCoord, linkKey } from './geometry.js';
import type { BetaResolveContext, MeshNode, PathPacket } from './types.js';

export type BetaObserverEntry = {
  observerId: string;
  packet: PathPacket;
  rx: MeshNode;
  hashes: string[];
  hops: string[];
};

export type BetaCanonicalGroup = {
  canonicalHashes: string[];
  members: BetaObserverEntry[];
};

export type BetaSharedDecode = {
  canonicalHashes: string[];
  hops: ReadonlyMap<number, DecodedHop>;
  hopConfidences: ReadonlyMap<number, number>;
  score?: number;
  baselineScore?: number;
};

export const HELD_PATH_REFINEMENT_MARGIN = AMBIG_DELTA;

export type BetaPathProjection = {
  confidence: number;
  extraPurplePaths: [number, number][][];
  nodeIds: string[];
  purplePath: [number, number][] | null;
  remainingHops: number;
  resolvedHopCount: number;
};

function pathsArePrefixCompatible(a: readonly string[], b: readonly string[]): boolean {
  const length = Math.min(a.length, b.length);
  for (let position = 0; position < length; position++) {
    const left = normalizePathHash(a[position]);
    const right = normalizePathHash(b[position]);
    const shortestLength = Math.min(left.length, right.length);
    if (left.slice(0, shortestLength) !== right.slice(0, shortestLength)) return false;
  }
  return true;
}

export function mergeCompatiblePathHashes(a: readonly string[], b: readonly string[]): string[] | null {
  if (!pathsArePrefixCompatible(a, b)) return null;
  const merged: string[] = [];
  const length = Math.max(a.length, b.length);
  for (let position = 0; position < length; position++) {
    const left = normalizePathHash(a[position]);
    const right = normalizePathHash(b[position]);
    merged.push(left.length >= right.length ? left : right);
  }
  return merged;
}

function pathSpecificity(hashes: readonly string[]): number {
  return hashes.reduce((total, hash) => total + normalizePathHash(hash).length, 0);
}

/** Group observer views exactly as the lazy resolver does: compatible prefixes share one decode. */
export function groupCompatibleObservations(entries: readonly BetaObserverEntry[]): BetaCanonicalGroup[] {
  const sorted = [...entries]
    .filter((entry) => entry.hops.length > 0)
    .sort((a, b) => pathSpecificity(b.hops) - pathSpecificity(a.hops)
      || b.hops.length - a.hops.length
      || a.observerId.localeCompare(b.observerId));
  const groups: BetaCanonicalGroup[] = [];
  for (const entry of sorted) {
    const compatible = groups.flatMap((group) => {
      const merged = mergeCompatiblePathHashes(group.canonicalHashes, entry.hops);
      return merged ? [{ group, merged }] : [];
    });
    // A coarse one-byte observation can match two conflicting confirmed
    // routes. Keep it separate instead of attaching it to whichever group was
    // encountered first and inheriting arbitrary multibyte anchors.
    const exact = compatible.find(({ group }) => (
      group.canonicalHashes.length === entry.hops.length
      && group.canonicalHashes.every((hash, position) => (
        normalizePathHash(hash) === normalizePathHash(entry.hops[position])
      ))
    ));
    const selected = exact ?? (compatible.length === 1 ? compatible[0] : undefined);
    const existing = selected?.group;
    if (existing) {
      existing.members.push(entry);
      existing.canonicalHashes = selected!.merged;
    } else {
      groups.push({ canonicalHashes: entry.hops.map(normalizePathHash), members: [entry] });
    }
  }
  return groups;
}

function currentHourBucket(bucketHours: number): number {
  return Math.floor(new Date().getUTCHours() / bucketHours);
}

function uniqueRegions(entries: readonly BetaObserverEntry[]): string[] {
  const regions = new Set(entries.map((entry) => entry.rx.iata ?? 'unknown'));
  regions.add('unknown');
  return [...regions];
}

function directAnchorMap(group: BetaCanonicalGroup): Map<number, ObserverAnchor[]> {
  const anchors = new Map<number, ObserverAnchor[]>();
  for (const entry of group.members) {
    if (!hasCoords(entry.rx)) continue;
    const position = entry.hops.length - 1;
    if (position < 0) continue;
    const hash = entry.hops[position];
    if (!hash || !pathsArePrefixCompatible(
      [group.canonicalHashes[position] ?? ''],
      [hash],
    )) continue;
    const values = anchors.get(position) ?? [];
    if (!values.some((value) => value.nodeId === entry.observerId)) {
      values.push({
        lat: entry.rx.lat!,
        lon: entry.rx.lon!,
        nodeId: entry.observerId,
        elevationM: entry.rx.elevation_m,
      });
    }
    anchors.set(position, values);
  }
  return anchors;
}

/** Resolve only collision-free 2/3-byte observations into hard trellis locks. */
function confirmedMultibyteAssignments(
  group: BetaCanonicalGroup,
  candidates: readonly MeshNode[],
  restrictToBritishIsles: boolean,
): Map<number, string> {
  const evidenceByPosition = new Map<number, Set<string>>();
  for (const member of group.members) {
    for (let position = 0; position < member.hops.length; position++) {
      const hash = normalizePathHash(member.hops[position]);
      if (hash.length < 4) continue;
      const matches = candidates.filter(node => nodePathHash(node.node_id, hash) === hash
        && (!restrictToBritishIsles || !hasCoords(node) || isInServiceArea(node.lat!, node.lon!)));
      if (matches.length !== 1) continue;
      const values = evidenceByPosition.get(position) ?? new Set<string>();
      values.add(matches[0]!.node_id);
      evidenceByPosition.set(position, values);
    }
  }

  const confirmed = new Map<number, string>();
  for (const [position, values] of evidenceByPosition) {
    if (values.size === 1) confirmed.set(position, values.values().next().value!);
  }
  return confirmed;
}

function regionalMaximum(regions: readonly string[], read: (region: string) => number | undefined): number {
  let best = 0;
  for (const region of regions) best = Math.max(best, read(region) ?? 0);
  return best;
}

function marginConfidence(hop: DecodedHop): number {
  if (hop.nodeId === null) return 0;
  if (!Number.isFinite(hop.margin)) return 1;
  return clamp(1 - Math.exp(-Math.max(0, hop.margin) / Math.max(AMBIG_DELTA, 0.001)), 0, 1);
}

/** Build beta's evidence provider and invoke the repository-wide shared Viterbi decoder. */
export function decodeBetaCanonicalGroup(
  group: BetaCanonicalGroup,
  context: BetaResolveContext,
  stickyMap?: ReadonlyMap<string, string>,
  stickyAgeFraction?: number,
  fixed?: ReadonlyMap<number, string>,
  baselineNodeIds?: readonly string[],
): BetaSharedDecode {
  const canonicalHashes = group.canonicalHashes.map(normalizePathHash).filter(Boolean);
  const sourceNode = group.members
    .map((entry) => entry.packet.src_node_id
      ? context.nodesById.get(entry.packet.src_node_id) ?? null
      : null)
    .find(hasCoords);
  const observerCoordinates = group.members
    .map((entry) => entry.rx)
    .filter(hasCoords)
    .map((node) => ({ lat: node.lat!, lon: node.lon! }));
  if (sourceNode) observerCoordinates.push({ lat: sourceNode.lat!, lon: sourceNode.lon! });
  // A flood can wander many hops beyond the receiving observer's region.
  // A one-hop region bound silently discarded the start of long routes.
  const bounds = buildObserverBounds(observerCoordinates, pathingConfig.maxHopKm * Math.max(1, canonicalHashes.length));
  const candidateNodes = [...context.repeaterNodes];
  if (context.learningModel.champion) {
    for (const node of context.nodesById.values()) {
      if (!isValidMapCoord(node.lat, node.lon) && (node.role === null || node.role === 2)
          && context.learningModel.champion.prefixCounts.has(`${node.node_id.slice(0, 2).toUpperCase()}|${node.node_id}`)) {
        candidateNodes.push(node);
      }
    }
  }
  const candidateEvidence: CandidateNodeEvidence[] = candidateNodes.map((node) => ({
    nodeId: node.node_id,
    name: node.name,
    lat: hasCoords(node) ? node.lat : null,
    lon: hasCoords(node) ? node.lon : null,
    elevationM: node.elevation_m,
  }));
  const restrictToBritishIsles = context.restrictToBritishIsles === true;
  const candidatesByHash = indexCandidatesByHash(
    canonicalHashes, candidateEvidence, bounds, Boolean(context.learningModel.champion), restrictToBritishIsles,
  );
  const confirmed = confirmedMultibyteAssignments(group, [...context.nodesById.values()], restrictToBritishIsles);
  // A confirmed relay may sit outside the observer-only candidate bound on a
  // long path. Preserve that direct evidence explicitly before locking it.
  for (const [position, nodeId] of confirmed) {
    const hash = canonicalHashes[position];
    const node = context.nodesById.get(nodeId);
    if (!hash || !hasCoords(node)) continue;
    const values = candidatesByHash.get(hash) ?? [];
    if (!values.some((candidate) => candidate.nodeId === nodeId)) {
      values.push({
        nodeId: node.node_id,
        name: node.name,
        lat: node.lat!,
        lon: node.lon!,
        elevationM: node.elevation_m,
      });
      candidatesByHash.set(hash, values);
    }
  }
  const locked = new Map(fixed ?? []);
  for (const [position, nodeId] of confirmed) locked.set(position, nodeId);
  const anchors = directAnchorMap(group);
  const regions = uniqueRegions(group.members);
  const bucketHours = context.learningModel.bucketHours || 6;
  const bucket = currentHourBucket(bucketHours);
  const stickyStrength = clamp(1 - Number(stickyAgeFraction ?? 0), 0, 1);
  const champion = context.learningModel.champion;
  const confirmedEdges = new Set<string>();
  for (let position = 1; position < canonicalHashes.length; position++) {
    const from = confirmed.get(position - 1);
    const to = confirmed.get(position);
    if (from && to) confirmedEdges.add(transitionKey(from, to));
  }
  for (const member of group.members) {
    const first = confirmed.get(0);
    const last = confirmed.get(member.hops.length - 1);
    if (first && member.packet.src_node_id) confirmedEdges.add(transitionKey(member.packet.src_node_id, first));
    if (last) confirmedEdges.add(transitionKey(last, member.observerId));
  }

  const evidence: PathDecoderEvidence = {
    weights: SCORE,
    maxHopKm: pathingConfig.maxHopKm,
    distanceDecayKm: DIST_DECAY_KM,
    mlDominantThreshold: ML_DOMINANT_THRESHOLD,
    unresolvedBaseline: NULL_BASELINE,
    ambiguityDelta: AMBIG_DELTA,
    maxColumnCandidates: MAX_COL,
    candidatesByHash,
    fixed: locked.size > 0 ? locked : undefined,
    sourceAnchor: sourceNode ? {
      lat: sourceNode.lat!,
      lon: sourceNode.lon!,
      nodeId: sourceNode.node_id,
      elevationM: sourceNode.elevation_m,
    } : undefined,
    endpointTransitionsGateOnly: !champion,
    scoreDirectAnchorTransitions: Boolean(champion),
    requireUnpositionedTransitionEvidence: Boolean(champion),
    directAnchors: (position) => anchors.get(position) ?? [],
    prefixProbability: (nodeId, hash, previousHash) => {
      const prefix = normalizePathHash(hash).slice(0, 2);
      if (champion) return champion.prefixCounts.get(prefixCountKey(prefix, nodeId)) ?? 0;
      const previous = normalizePathHash(previousHash).slice(0, 2);
      const learned = regionalMaximum(regions, (region) => (
        context.learningModel.prefixProbabilities.get(regionalPrefixKey(region, prefix, previous, nodeId))
        ?? context.learningModel.prefixProbabilities.get(regionalPrefixKey(region, prefix, '', nodeId))
      ));
      const sticky = stickyMap?.get(prefix) === nodeId ? stickyStrength : 0;
      return Math.max(learned, sticky);
    },
    positionPrefixCount: (position, nodeId, hash) => (
      champion?.positionPrefixCounts.get(positionPrefixKey(hash.slice(0, 2), position, nodeId)) ?? 0
    ),
    corridorPriorCount: (position, nodeId) => {
      let best = 0;
      for (const member of group.members) {
        if (position >= member.hops.length || !member.packet.src_node_id) continue;
        best = Math.max(best, champion?.corridorCounts.get(
          corridorKey(member.packet.src_node_id, member.observerId, position, nodeId),
        ) ?? 0);
      }
      return best;
    },
    observerDistance: (candidate) => {
      if (!champion) return 0;
      let nearest = Infinity;
      for (const member of group.members) {
        if (hasCoords(member.rx)) nearest = Math.min(nearest, distanceKm(candidate, { lat: member.rx.lat!, lon: member.rx.lon! }));
      }
      return Number.isFinite(nearest) ? -nearest / OBSERVER_DISTANCE_DECAY_KM : 0;
    },
    corridorInterpolation: (position, _pathLength, candidate) => {
      if (!champion || !sourceNode) return 0;
      let nearest = Infinity;
      for (const member of group.members) {
        if (position >= member.hops.length || !hasCoords(member.rx)) continue;
        const fraction = member.hops.length <= 1 ? 0.5 : position / (member.hops.length - 1);
        nearest = Math.min(nearest, distanceKm(candidate, {
          lat: sourceNode.lat! + (member.rx.lat! - sourceNode.lat!) * fraction,
          lon: sourceNode.lon! + (member.rx.lon! - sourceNode.lon!) * fraction,
        }));
      }
      return Number.isFinite(nearest) ? -nearest / CORRIDOR_INTERPOLATION_KM : 0;
    },
    mlPrefixScore: () => 0,
    directedEdgeScore: (fromNodeId, toNodeId) => regionalMaximum(regions, (region) => (
      context.learningModel.edgeScores.get(edgeKey(region, bucket, fromNodeId, toNodeId))
      ?? context.learningModel.edgeScores.get(edgeKey(region, -1, fromNodeId, toNodeId))
    )),
    transitionProbability: (fromNodeId, toNodeId) => champion
      ? champion.transitionCounts.get(transitionKey(fromNodeId, toNodeId)) ?? 0
      : regionalMaximum(regions, (region) => (
      context.learningModel.transitionProbabilities.get(regionalTransitionKey(region, fromNodeId, toNodeId))
    )),
    positionConditionalTransition: (position, fromNodeId, toNodeId) => (
      champion?.positionTransitionCounts.get(positionTransitionKey(position, fromNodeId, toNodeId)) ?? 0
    ),
    isItmViable: (fromNodeId, toNodeId) => champion != null
      && context.linkMetrics.get(linkKey(fromNodeId, toNodeId))?.itm_viable === true,
    motifProbability: (fromNodeId, toNodeId) => regionalMaximum(regions, (region) => (
      context.learningModel.motifProbabilities.get(motifKey(region, bucket, 2, `${fromNodeId}>${toNodeId}`))
      ?? context.learningModel.motifProbabilities.get(motifKey(region, -1, 2, `${fromNodeId}>${toNodeId}`))
    )),
    hasObservedLink: (fromNodeId, toNodeId) => {
      const metrics = context.linkMetrics.get(linkKey(fromNodeId, toNodeId));
      return Math.max(
        Number(metrics?.observed_count ?? 0),
        Number(metrics?.multibyte_observed_count ?? 0),
      ) >= 2;
    },
    physicalTransition: (from, to) => {
      const metrics = from.nodeId && to.nodeId
        ? context.linkMetrics.get(linkKey(from.nodeId, to.nodeId))
        : undefined;
      const physics = evaluatePhysicalHop(from, to, {
        maxHopKm: pathingConfig.maxHopKm,
        earthEffectiveRadiusM: pathingConfig.earthEffectiveRadiusM,
        behindEarthToleranceKm: pathingConfig.behindEarthToleranceKm,
        impossibleLinkPathlossDb: pathingConfig.impossibleLinkPathlossDb,
        pathlossDb: metrics?.itm_path_loss_db,
        antennaHeightM: pathingConfig.defaultAntennaHeightM,
      });
      return {
        // Radio observations identify an actual edge. Terrain and current
        // coordinates are estimates and cannot disprove that identity.
        possible: confirmedEdges.has(`${from.nodeId}|${to.nodeId}`)
          || (champion?.verifiedEdgeCounts.get(`${from.nodeId}|${to.nodeId}`) ?? 0) >= 2
          || physics.possible,
        score: pathingConfig.physicsSoftMarginWeight * physics.softMargin,
      };
    },
  };

  const decoded = decodePathWithScore(canonicalHashes, evidence);
  const hops = decoded.hops;
  // Identity in a collision-free multibyte observation is direct evidence,
  // even when the node has since moved or has no usable map coordinates.
  // Preserve those IDs if missing geometry prevents a complete trellis solve.
  for (const [position, nodeId] of confirmed) {
    const node = context.nodesById.get(nodeId);
    if (!node) continue;
    hops.set(position, {
      hash: canonicalHashes[position]!, nodeId, name: node.name,
      lat: hasCoords(node) ? node.lat : null,
      lon: hasCoords(node) ? node.lon : null,
      margin: Infinity, ambiguous: false,
    });
  }
  const hopConfidences = new Map<number, number>();
  for (const [position, hop] of hops) hopConfidences.set(position, marginConfidence(hop));
  return {
    canonicalHashes,
    hops,
    hopConfidences,
    score: decoded.score,
    ...(baselineNodeIds
      ? { baselineScore: scoreFixedPath(canonicalHashes, baselineNodeIds, evidence) }
      : {}),
  };
}

function hardHopPossible(from: MeshNode, to: MeshNode, context: BetaResolveContext): boolean {
  if (!hasCoords(from) || !hasCoords(to)) return false;
  if ((context.learningModel.champion?.verifiedEdgeCounts.get(`${from.node_id}|${to.node_id}`) ?? 0) >= 2) return true;
  return evaluatePhysicalHop(
    { lat: from.lat!, lon: from.lon!, elevationM: from.elevation_m },
    { lat: to.lat!, lon: to.lon!, elevationM: to.elevation_m },
    {
      maxHopKm: pathingConfig.maxHopKm,
      earthEffectiveRadiusM: pathingConfig.earthEffectiveRadiusM,
      behindEarthToleranceKm: pathingConfig.behindEarthToleranceKm,
      impossibleLinkPathlossDb: pathingConfig.impossibleLinkPathlossDb,
      pathlossDb: context.linkMetrics.get(linkKey(from.node_id, to.node_id))?.itm_path_loss_db,
      antennaHeightM: pathingConfig.defaultAntennaHeightM,
    },
  ).possible;
}

/** Check every held relay hop, including source and repeater→observer endpoints. */
export function heldPathIsPhysicallyPossible(
  group: BetaCanonicalGroup,
  context: BetaResolveContext,
  nodeIds: readonly string[],
): boolean {
  if (nodeIds.length !== group.canonicalHashes.length || nodeIds.length === 0) return false;
  const nodes = nodeIds.map((nodeId, position) => {
    const node = context.nodesById.get(nodeId);
    const hash = normalizePathHash(group.canonicalHashes[position]);
    return node && nodePathHash(node.node_id, hash) === hash ? node : null;
  });
  if (nodes.some(node => !hasCoords(node)
    || (context.restrictToBritishIsles && !isInServiceArea(node.lat!, node.lon!)))) return false;
  for (let position = 1; position < nodes.length; position++) {
    if (!hardHopPossible(nodes[position - 1]!, nodes[position]!, context)) return false;
  }
  for (const member of group.members) {
    const source = member.packet.src_node_id
      ? context.nodesById.get(member.packet.src_node_id)
      : undefined;
    if (source && !hardHopPossible(source, nodes[0]!, context)) return false;
    const terminalPosition = member.hops.length - 1;
    const terminalRelay = nodes[terminalPosition];
    if (!terminalRelay || !hardHopPossible(terminalRelay, member.rx, context)) return false;
  }
  return true;
}

export type HeldPathDecode = BetaSharedDecode & {
  held: boolean;
  physical: boolean;
  refined: boolean;
};

function materializeHeldDecode(
  group: BetaCanonicalGroup,
  context: BetaResolveContext,
  nodeIds: readonly string[],
  evidence: BetaSharedDecode,
): BetaSharedDecode {
  const canonicalHashes = group.canonicalHashes.map(normalizePathHash).filter(Boolean);
  const hops = new Map<number, DecodedHop>();
  const hopConfidences = new Map<number, number>();
  for (let position = 0; position < canonicalHashes.length; position++) {
    const node = context.nodesById.get(nodeIds[position]!);
    const current = evidence.hops.get(position);
    const unchanged = current?.nodeId === node?.node_id;
    hops.set(position, {
      hash: canonicalHashes[position]!,
      nodeId: node?.node_id ?? null,
      name: node?.name ?? null,
      lat: node?.lat ?? null,
      lon: node?.lon ?? null,
      margin: unchanged ? current!.margin : 0,
      ambiguous: !unchanged || current!.ambiguous,
    });
    hopConfidences.set(position, unchanged ? evidence.hopConfidences.get(position) ?? 0 : 0);
  }
  return { canonicalHashes, hops, hopConfidences, score: evidence.baselineScore };
}

/** Reconsider the whole chain when later observers supply better evidence. */
export function decodeBetaCanonicalGroupWithHeldPath(
  group: BetaCanonicalGroup,
  context: BetaResolveContext,
  heldNodeIds: readonly string[] | undefined,
  stickyMap?: ReadonlyMap<string, string>,
  stickyAgeFraction?: number,
): HeldPathDecode {
  if (!heldNodeIds || !heldPathIsPhysicallyPossible(group, context, heldNodeIds)) {
    return {
      ...decodeBetaCanonicalGroup(group, context, stickyMap, stickyAgeFraction),
      held: false,
      physical: false,
      refined: false,
    };
  }

  const candidate = decodeBetaCanonicalGroup(group, context, stickyMap, stickyAgeFraction, undefined, heldNodeIds);
  const changed = heldNodeIds.some((nodeId, position) => candidate.hops.get(position)?.nodeId !== nodeId);
  if (changed && Number.isFinite(candidate.score)
      && (!Number.isFinite(candidate.baselineScore)
        || candidate.score! >= candidate.baselineScore! + HELD_PATH_REFINEMENT_MARGIN)) {
    return { ...candidate, held: true, physical: true, refined: true };
  }
  return {
    ...materializeHeldDecode(group, context, heldNodeIds, candidate),
    held: true,
    physical: true,
    refined: false,
  };
}

type PositionedPoint = {
  coordinate: [number, number];
  nodeId: string;
  position: number;
  receiver: boolean;
};

function shouldPrependSource(source: MeshNode | null, decoded: BetaSharedDecode): source is MeshNode {
  // A one-byte prefix match is not an identity match. Only omit the source
  // when the first resolved relay already represents that exact node.
  return hasCoords(source) && decoded.hops.get(0)?.nodeId !== source.node_id;
}

/** Project one observer's DTO path from its group's canonical decode without inventing fallback edges. */
export function projectCanonicalPathForObserver(
  entry: BetaObserverEntry,
  decoded: BetaSharedDecode,
  context: BetaResolveContext,
  source: MeshNode | null,
): BetaPathProjection {
  const points: PositionedPoint[] = [];
  if (shouldPrependSource(source, decoded)) {
    points.push({
      coordinate: [source.lat!, source.lon!],
      nodeId: source.node_id,
      position: -1,
      receiver: false,
    });
  }

  let confidenceTotal = 0;
  let resolvedHopCount = 0;
  for (let position = 0; position < entry.hops.length; position++) {
    const hop = decoded.hops.get(position);
    confidenceTotal += decoded.hopConfidences.get(position) ?? 0;
    if (!hop || hop.nodeId === null || hop.lat === null || hop.lon === null) continue;
    resolvedHopCount += 1;
    points.push({
      coordinate: [hop.lat, hop.lon],
      nodeId: hop.nodeId,
      position,
      receiver: false,
    });
  }
  points.push({
    coordinate: [entry.rx.lat!, entry.rx.lon!],
    nodeId: entry.rx.node_id,
    position: entry.hops.length,
    receiver: true,
  });

  const rawSegments: Array<{ path: [number, number][]; receiver: boolean }> = [];
  let current: PositionedPoint[] = [];
  for (const point of points) {
    const previous = current[current.length - 1];
    if (!previous || point.position === previous.position + 1) {
      current.push(point);
      continue;
    }
    if (current.length >= 2) {
      rawSegments.push({ path: current.map((value) => value.coordinate), receiver: current.some((value) => value.receiver) });
    }
    current = [point];
  }
  if (current.length >= 2) {
    rawSegments.push({ path: current.map((value) => value.coordinate), receiver: current.some((value) => value.receiver) });
  }

  let primaryIndex = rawSegments.findIndex((segment) => segment.receiver);
  if (primaryIndex < 0 && rawSegments.length > 0) {
    primaryIndex = rawSegments.reduce(
      (best, segment, index) => segment.path.length > rawSegments[best]!.path.length ? index : best,
      0,
    );
  }
  const purplePath = primaryIndex >= 0 ? rawSegments[primaryIndex]!.path : null;
  const extraPurplePaths = rawSegments
    .filter((_, index) => index !== primaryIndex)
    .map((segment) => segment.path);
  const rawConfidence = entry.hops.length > 0 ? confidenceTotal / entry.hops.length : 0;
  const confidence = clamp(
    rawConfidence * context.learningModel.confidenceScale + context.learningModel.confidenceBias,
    0,
    1,
  );

  return {
    confidence,
    extraPurplePaths,
    nodeIds: [...new Set(points.map((point) => point.nodeId))],
    purplePath,
    remainingHops: Math.max(0, entry.hops.length - resolvedHopCount),
    resolvedHopCount,
  };
}
