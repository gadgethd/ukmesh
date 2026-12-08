import type { IncomingMessage } from 'node:http';
import type { VerifyClientCallbackAsync, WebSocket } from 'ws';
import {
  InvalidPublicNetworkScopeError,
  PublicAllScopeForbiddenError,
  resolvePublicNetworkScope,
} from '../http/requestScope.js';
import { trustedClientIp } from '../http/trustedProxy.js';
import { websocketAdmissionsTotal } from '../metrics/websocket.js';
import { parseRegionFilter } from '../regions/filter.js';
import { ApiInputError } from '../platform/apiInputError.js';
import { websocketAdmissionDecision } from './limits.js';
import { validPacketCursor } from './packetJournal.js';
import {
  WS_HANDSHAKES_PER_IP_PER_MINUTE, WS_MAX_CONNECTIONS, WS_MAX_CONNECTIONS_PER_IP,
  WS_MAX_PENDING_HANDSHAKES,
} from './socketSettings.js';

export function createSocketAdmission(activeConnections: () => number,
  cursorBounds: () => Promise<{ head: string; floor: string }>) {
  const ALLOWED_ORIGINS = (process.env['ALLOWED_ORIGINS'] ?? '')
    .split(',')
    .map(s => s.trim())
    .filter(Boolean);
  let pendingHandshakes = 0;
  const connectionsByPeer = new Map<string, number>();
  const handshakeWindows = new Map<string, { startedAt: number; count: number }>();
  const pendingHandshakeTimers = new WeakMap<IncomingMessage['socket'], NodeJS.Timeout>();

  const releasePendingHandshake = (req: IncomingMessage): void => {
    const timer = pendingHandshakeTimers.get(req.socket);
    if (!timer) return;
    clearTimeout(timer);
    pendingHandshakeTimers.delete(req.socket);
    pendingHandshakes = Math.max(0, pendingHandshakes - 1);
  };

  const starts = new WeakMap<IncomingMessage, { cursor: string; expired: boolean }>();

  const verifyClient: VerifyClientCallbackAsync = (info, done) => {
    const origin = info.origin;
    if (origin && !ALLOWED_ORIGINS.includes(origin)) {
      websocketAdmissionsTotal.inc({ outcome: 'origin_denied' });
      done(false, 403, 'Forbidden');
      return;
    }
    try {
      const reqUrl = new URL(info.req.url ?? '/', 'http://localhost');
      resolvePublicNetworkScope(reqUrl.searchParams.get('network'), info.req.headers);
      const regions = reqUrl.searchParams.getAll('region');
      parseRegionFilter(regions.length > 1 ? regions : regions[0]);
    } catch (error) {
      if (error instanceof InvalidPublicNetworkScopeError) {
        websocketAdmissionsTotal.inc({ outcome: 'scope_denied' });
        done(false, 400, 'Invalid network scope');
        return;
      }
      if (!(error instanceof PublicAllScopeForbiddenError) && !(error instanceof ApiInputError)) throw error;
      websocketAdmissionsTotal.inc({ outcome: 'scope_denied' });
      done(false, 400, error.message);
      return;
    }
    const peer = trustedClientIp(info.req);
    const now = Date.now();
    if (handshakeWindows.size >= 4_096 && !handshakeWindows.has(peer)) {
      const oldest = handshakeWindows.keys().next().value as string | undefined;
      if (oldest) handshakeWindows.delete(oldest);
    }
    let peerWindow = handshakeWindows.get(peer);
    if (!peerWindow || now - peerWindow.startedAt >= 60_000) {
      peerWindow = { startedAt: now, count: 0 };
      handshakeWindows.set(peer, peerWindow);
    }
    peerWindow.count += 1;
    if (
      peerWindow.count > WS_HANDSHAKES_PER_IP_PER_MINUTE
      || (connectionsByPeer.get(peer) ?? 0) >= WS_MAX_CONNECTIONS_PER_IP
    ) {
      websocketAdmissionsTotal.inc({ outcome: 'rate_limited' });
      done(false, 429, 'Too Many Requests', { 'Retry-After': '5' });
      return;
    }
    const admission = websocketAdmissionDecision(
      { activeConnections: activeConnections(), pendingHandshakes },
      {
        maxConnections: WS_MAX_CONNECTIONS,
        maxPendingHandshakes: WS_MAX_PENDING_HANDSHAKES,
      },
    );
    if (!admission.allowed) {
      websocketAdmissionsTotal.inc({ outcome: 'capacity_denied' });
      done(false, admission.statusCode, admission.reason, { 'Retry-After': '5' });
      return;
    }
    const params = new URL(info.req.url ?? '/', 'http://localhost').searchParams;
    const cursor = params.get('cursor');
    if (cursor !== null && (!validPacketCursor(cursor) || params.getAll('cursor').length > 1)) {
      done(false, 400, 'Invalid packet cursor');
      return;
    }
    pendingHandshakes += 1;
    const timer = setTimeout(() => {
      releasePendingHandshake(info.req);
      if (!info.req.socket.destroyed) done(false, 503, 'Packet journal temporarily unavailable');
    }, 10_000);
    timer.unref();
    pendingHandshakeTimers.set(info.req.socket, timer);
    const accept = () => {
      websocketAdmissionsTotal.inc({ outcome: 'accepted' });
      done(true);
    };
    if (params.get('control_only') === '1' && params.get('initial_state') === '0') {
      accept();
      return;
    }
    // Capture the starting position before the upgrade can be observed by a publisher.
    void cursorBounds().then(({ head, floor }) => {
      if (info.req.socket.destroyed || !pendingHandshakeTimers.has(info.req.socket)) return;
      starts.set(info.req, { cursor: cursor ?? head,
        expired: cursor !== null && (BigInt(cursor) < BigInt(floor) || BigInt(cursor) > BigInt(head)) });
      accept();
    }, () => {
      if (!pendingHandshakeTimers.has(info.req.socket)) return;
      releasePendingHandshake(info.req);
      if (!info.req.socket.destroyed) done(false, 503, 'Packet journal temporarily unavailable');
    });
  };

  function connect(ws: WebSocket, req: IncomingMessage) {
    releasePendingHandshake(req);
    const peer = trustedClientIp(req);
    connectionsByPeer.set(peer, (connectionsByPeer.get(peer) ?? 0) + 1);
    ws.once('close', () => {
      const remaining = Math.max(0, (connectionsByPeer.get(peer) ?? 1) - 1);
      if (remaining === 0) connectionsByPeer.delete(peer);
      else connectionsByPeer.set(peer, remaining);
    });
    const start = starts.get(req);
    starts.delete(req);
    return start;
  }

  return { verifyClient, connect };
}
