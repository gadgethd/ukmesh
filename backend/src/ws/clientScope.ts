import type { LivePacket, WSMessage } from '../types/index.js';
import { networkMatchesScope } from '../networks.js';

export type ClientScope = {
  network?: string;
  observer?: string;
  region?: string;
  nodeIds: Set<string>;
};

export function normalizeObserver(value: string | null): string | undefined {
  const trimmed = String(value ?? '').trim().toLowerCase();
  return trimmed && /^[0-9a-f]{64}$/.test(trimmed) ? trimmed : undefined;
}

export function packetMatchesScope(packet: Partial<LivePacket>, scope: ClientScope): boolean {
  if (scope.region && packet.regionScope !== `#${scope.region}`) return false;
  if (scope.network && packet.network && !networkMatchesScope(packet.network, scope.network)) return false;
  if (!scope.network && !scope.observer && packet.network === 'test') return false;
  if (scope.observer) {
    // rxNodeId is a hex public key — always lowercase; no allocation needed
    return (packet.rxNodeId ?? '') === scope.observer;
  }
  return true;
}

function nodeMatchesScope(nodeId: string | undefined, scope: ClientScope): boolean {
  if (!nodeId) return false;
  // IDs are pre-normalised to lowercase at broadcast time; no allocation needed
  if (!scope.region && scope.observer && nodeId === scope.observer) return true;
  return scope.nodeIds.has(nodeId);
}

export function shouldSendMessage(msg: WSMessage, scope: ClientScope): boolean {
  if (msg.type === 'packet') {
    return packetMatchesScope(msg.data as Partial<LivePacket>, scope);
  }

  if (msg.type === 'node_update') {
    const data = msg.data as { nodeId?: string; network?: string; observerId?: string };
    if (scope.network && data.network && !networkMatchesScope(data.network, scope.network)) return false;
    if (!scope.network && !scope.observer && data.network === 'test') return false;
    if (!scope.region && !scope.network && !scope.observer) return true;
    if (scope.observer && data.observerId && data.observerId !== scope.observer && !nodeMatchesScope(data.nodeId, scope)) {
      return false;
    }
    return nodeMatchesScope(data.nodeId, scope);
  }

  if (msg.type === 'node_upsert') {
    const data = msg.data as { node_id?: string; network?: string; observer_id?: string };
    if (scope.network && data.network && !networkMatchesScope(data.network, scope.network)) return false;
    if (!scope.network && !scope.observer && data.network === 'test') return false;
    if (!scope.region && !scope.network && !scope.observer) return true;
    if (scope.region) return nodeMatchesScope(data.node_id, scope);
    if (scope.observer) {
      if (data.observer_id && data.observer_id === scope.observer) return true;
      if (data.observer_id && data.observer_id !== scope.observer && !nodeMatchesScope(data.node_id, scope)) {
        return false;
      }
    }
    return nodeMatchesScope(data.node_id, scope);
  }

  if (msg.type === 'link_update') {
    const data = msg.data as { node_a_id?: string; node_b_id?: string };
    return scope.region
      ? nodeMatchesScope(data.node_a_id, scope) && nodeMatchesScope(data.node_b_id, scope)
      : nodeMatchesScope(data.node_a_id, scope) || nodeMatchesScope(data.node_b_id, scope);
  }

  return true;
}

export function trackScopedNodes(msg: WSMessage, scope: ClientScope): void {
  // Packet endpoints are not evidence of Phase A relay membership.
  if (scope.region) return;
  if (msg.type === 'packet') {
    // rxNodeId/srcNodeId are hex public keys — always lowercase
    const data = msg.data as Partial<LivePacket>;
    if (data.rxNodeId)  scope.nodeIds.add(data.rxNodeId);
    if (data.srcNodeId) scope.nodeIds.add(data.srcNodeId);
    return;
  }

  if (msg.type === 'node_upsert') {
    // node_id is pre-normalised to lowercase at broadcast time
    const data = msg.data as { node_id?: string };
    if (data.node_id) scope.nodeIds.add(data.node_id);
  }
}
