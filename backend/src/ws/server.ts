import { WebSocketServer, WebSocket } from 'ws';
import type { IncomingMessage, Server } from 'node:http';
import type { WSMessage, LivePacket } from '../types/index.js';
import { getWsPrivateParticipantRows } from '../repositories/nodeReads.js';
import { resolvePublicNetworkScope } from '../http/requestScope.js';
import { BoundedAsyncGate, BoundedTaskQueueFullError } from './limits.js';
import { authorizePublicWsMessage } from './privacy.js';
import { createPacketJournal, packetCursorBounds } from './packetJournal.js';
import { subscribeLive } from './liveBus.js';
import { createPublicPolicyReader } from '../privacy/policyReader.js';
import { query } from '../db/runtime.js';
import { createPublicBatch } from '../privacy/publicBatch.js';
import { websocketClients, publicLiveOutcomesTotal, websocketSnapshotAge } from '../metrics/websocket.js';
import { serializeColumnInitialState, serializeLegacyInitialState } from './initialStateWire.js';
import { readSnapshotWithRetry } from './snapshotRead.js';
import { parseRegionFilter } from '../regions/filter.js';
import { INITIAL_STATE_COLUMNS_FORMAT, INITIAL_STATE_FORMAT_PARAMETER } from '../contracts/initialStateColumns.generated.js';
import { type ClientScope, normalizeObserver, shouldSendMessage, trackScopedNodes } from './clientScope.js';
import { fetchInitialState } from './initialSnapshot.js';
import { attachPacketReplay, closeExpiredPacketCursor } from './packetReplaySession.js';
import { createSocketAdmission } from './socketAdmission.js';
import {
  WS_MAX_PAYLOAD_BYTES, WS_MAX_QUEUE_BYTES, WS_MAX_BUFFERED_BYTES, WS_INITIAL_STATE_CONCURRENCY,
  WS_INITIAL_STATE_QUEUE_MAX, WS_INITIAL_STATE_MAX_BYTES, WS_INITIAL_STATE_DB_TIMEOUT_MS, WS_HEARTBEAT_INTERVAL_MS,
} from './socketSettings.js';

export { type ClientScope, packetMatchesScope, shouldSendMessage, trackScopedNodes } from './clientScope.js';

const loadCurrentPublicPrivacyPolicy = createPublicPolicyReader(query);

const LOG_WS_PACKETS = process.env['LOG_WS_PACKETS'] === '1';
const WS_INITIAL_STATE_ENABLED = process.env['WS_INITIAL_STATE_ENABLED'] === '1';

export function initWebSocketServer(
  httpServer: Server,
  pathOptions: Omit<Parameters<typeof subscribeLive>[0], 'onLive'> = {},
): WebSocketServer {
  const initialStateGate = new BoundedAsyncGate(
    WS_INITIAL_STATE_CONCURRENCY,
    WS_INITIAL_STATE_QUEUE_MAX,
  );
  const missedPongs = new WeakMap<WebSocket, number>();

  // Pre-warm the initial state cache for common networks at startup so the
  // first connecting client doesn't pay the cold DB cost.
  const WARMUP_NETWORKS = (process.env['WARMUP_NETWORKS'] ?? '')
    .split(',').map(s => s.trim()).filter(Boolean);

  const warmInitialState = () => {
    for (const net of WARMUP_NETWORKS) {
      initialStateGate.run(() => fetchInitialState(loadCurrentPublicPrivacyPolicy, net, undefined)).catch(() => { /* best-effort */ });
    }
  };

  const journal = createPacketJournal(query, loadCurrentPublicPrivacyPolicy, getWsPrivateParticipantRows);
  const admission = createSocketAdmission(() => wss.clients.size, () => packetCursorBounds(query));
  const wss = new WebSocketServer({
    server: httpServer, path: '/ws', maxPayload: WS_MAX_PAYLOAD_BYTES, verifyClient: admission.verifyClient,
  });

  if (WARMUP_NETWORKS.length > 0) {
    const warmup = setTimeout(warmInitialState, 10_000).unref();
    // After startup the first reader refreshes an expired snapshot. The
    // full-day message read used to run every minute even with no readers.
    wss.once('close', () => clearTimeout(warmup));
  }

  const clientScopes = new Map<WebSocket, ClientScope>();
  const controlOnly = new WeakSet<WebSocket>();
  const disconnectSlowClient = (client: WebSocket, reason: string) => {
    console.warn(`[ws] disconnecting slow client: ${reason}`);
    client.terminate();
  };

  wss.on('connection', async (ws: WebSocket, req: IncomingMessage) => {
    const start = admission.connect(ws, req);
    missedPongs.set(ws, 0);
    ws.on('pong', () => missedPongs.set(ws, 0));
    console.log('[ws] client connected, total:', wss.clients.size);
    websocketClients.set(wss.clients.size);

    // Derive scope from query params (?network=teesside&observer=<pubkey>)
    const reqUrl  = new URL(req.url ?? '/', 'http://localhost');
    const network = resolvePublicNetworkScope(reqUrl.searchParams.get('network'), req.headers);
    const observer = normalizeObserver(reqUrl.searchParams.get('observer'));
    const region = parseRegionFilter(reqUrl.searchParams.get('region'));
    const scope: ClientScope = {
      network,
      observer,
      region,
      nodeIds: new Set<string>(),
    };
    clientScopes.set(ws, scope);
    if (!start) controlOnly.add(ws);
    const snapshotCursor = reqUrl.searchParams.get('packet_cursor') === '1' ? start?.cursor : undefined;

    // Install cleanup before initial-state work can reject, close the socket,
    // or outlive a client that disconnects during the database read.
    ws.on('close', () => {
      clientScopes.delete(ws);
      websocketClients.set(wss.clients.size);
      console.log('[ws] client disconnected, total:', wss.clients.size);
    });
    ws.on('error', (err) => {
      console.error('[ws] client error', err.message);
    });
    const columnInitialState = reqUrl.searchParams.get(INITIAL_STATE_FORMAT_PARAMETER) === INITIAL_STATE_COLUMNS_FORMAT;
    const format = columnInitialState ? INITIAL_STATE_COLUMNS_FORMAT : 'legacy';
    if (start?.expired) {
      closeExpiredPacketCursor(ws, format);
      return;
    }

    // Synthetic handshake probes explicitly opt out of the expensive initial
    // state. The WebSocket control-frame ping/pong still proves the full HTTP
    // upgrade and bidirectional socket path without touching PostgreSQL.
    const initialStateMode = reqUrl.searchParams.get('initial_state');
    const skipInitialState = initialStateMode === '0';
    const resumePackets = snapshotCursor !== undefined && reqUrl.searchParams.has('cursor')
      && initialStateMode === 'resume' && !observer && !region;
    if (skipInitialState) {
      // No application payload is required for a control-frame probe.
    } else if (resumePackets) {
      // A client that already has a snapshot can resume from the journal.
      ws.send(JSON.stringify({
        type: 'packet_resume', cursor: snapshotCursor,
        ...(columnInitialState ? { format: INITIAL_STATE_COLUMNS_FORMAT } : {}),
      }));
    } else if (WS_INITIAL_STATE_ENABLED) {
      const disconnected = new AbortController();
      const onClose = () => disconnected.abort();
      ws.once('close', onClose);
      const budget = AbortSignal.any([disconnected.signal,
        AbortSignal.timeout(Math.max(30_000, WS_INITIAL_STATE_DB_TIMEOUT_MS))]);
      try {
        // Back off outside the gate. Concurrent clients can still share a cold
        // snapshot if the client that started it disconnects.
        const entry = await readSnapshotWithRetry(() => initialStateGate.run(async () => {
          budget.throwIfAborted();
          return fetchInitialState(loadCurrentPublicPrivacyPolicy, network, observer, region, budget);
        }), budget);
        const { nodes, packets, messages, viableLinks } = entry;
        for (const node of nodes) {
          const nodeId = String((node as { node_id?: string }).node_id ?? '').toLowerCase();
          if (nodeId) scope.nodeIds.add(nodeId);
        }
        for (const packet of region ? [] : packets) {
          const rxNodeId = String((packet as { rx_node_id?: string }).rx_node_id ?? '').toLowerCase();
          const srcNodeId = String((packet as { src_node_id?: string }).src_node_id ?? '').toLowerCase();
          if (rxNodeId) scope.nodeIds.add(rxNodeId);
          if (srcNodeId) scope.nodeIds.add(srcNodeId);
        }
        const initMsg = {
          type: 'initial_state' as const,
          data: { nodes, packets, messages, viable_links: viableLinks },
          ts: Date.now(),
        };
        const serialized = columnInitialState
          ? await serializeColumnInitialState(initMsg, snapshotCursor, WS_INITIAL_STATE_MAX_BYTES, budget)
          : serializeLegacyInitialState(initMsg, snapshotCursor, WS_INITIAL_STATE_MAX_BYTES);
        if (serialized === null) {
          ws.close(1013, 'initial state is temporarily unavailable');
          return;
        }
        const current = await readSnapshotWithRetry(() => loadCurrentPublicPrivacyPolicy(budget), budget);
        if (!current || current.currentGeneration !== entry.generation) throw new Error('WS_INITIAL_STATE_POLICY_CHANGED');
        if (ws.readyState === WebSocket.OPEN) {
          websocketSnapshotAge.observe({ format }, Math.max(0, Date.now() - entry.ts) / 1000);
          ws.send(serialized);
        }
      } catch (err) {
        if (disconnected.signal.aborted) return;
        console.error('[ws] initial state error', (err as Error).message);
        ws.close(
          1013,
          err instanceof BoundedTaskQueueFullError
            ? 'initial state is busy'
            : 'initial state is temporarily unavailable',
        );
        return;
      } finally {
        ws.off('close', onClose);
      }
    } else {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({
          type: 'initial_state', cursor: snapshotCursor,
          data: { nodes: [], packets: [], messages: [], viable_links: [] },
          ts: Date.now(),
        } satisfies WSMessage));
      }
    }
    if (ws.readyState === WebSocket.OPEN && start) {
      attachPacketReplay(ws, journal, start.cursor, scope, format);
    }
  });
  wss.once('close', () => { void journal.close(); });

  const heartbeatTimer = setInterval(() => {
    for (const client of wss.clients) {
      if (client.readyState !== WebSocket.OPEN) continue;
      const missed = (missedPongs.get(client) ?? 0) + 1;
      if (missed > 2) {
        client.terminate();
        continue;
      }
      missedPongs.set(client, missed);
      client.ping();
    }
  }, WS_HEARTBEAT_INTERVAL_MS);
  heartbeatTimer.unref();
  wss.on('close', () => {
    clearInterval(heartbeatTimer);
  });

  const publicMessages = createPublicBatch<WSMessage>({
    maxItems: 10_000, maxBytes: WS_MAX_QUEUE_BYTES,
    loadPolicy: loadCurrentPublicPrivacyPolicy,
    refused: (outcome, count) => publicLiveOutcomesTotal.inc({ phase: 'ws', outcome }, count),
    deliver: (items, policy) => {
      // Query once for the captured broadcast batch, classify each event once,
      // then fan out synchronously. No stale per-client queues survive a fence.
      const authorized: Array<{ message: WSMessage; serialized: string; bytes: number }> = [];
      for (const item of items) {
        const message = authorizePublicWsMessage(item, policy);
        publicLiveOutcomesTotal.inc({ phase: 'ws', outcome: message ? 'authorized' : 'private' });
        if (message) {
          const serialized = JSON.stringify(message);
          authorized.push({ message, serialized, bytes: Buffer.byteLength(serialized) });
        }
      }
      for (const client of wss.clients) {
        if (client.readyState !== WebSocket.OPEN || controlOnly.has(client)) continue;
        const scope = clientScopes.get(client);
        const lines: string[] = [];
        let bytes = 0, packets = 0;
        for (const item of authorized) {
          if (scope && !shouldSendMessage(item.message, scope)) continue;
          if (scope) trackScopedNodes(item.message, scope);
          if (item.message.type === 'packet') packets++;
          lines.push(item.serialized); bytes += item.bytes + 1;
        }
        if (!lines.length) continue;
        if (client.bufferedAmount > WS_MAX_BUFFERED_BYTES || bytes > WS_MAX_QUEUE_BYTES) {
          if (packets) publicLiveOutcomesTotal.inc({ phase: 'socket_packet', outcome: 'slow_client' }, packets);
          disconnectSlowClient(client, 'public live delivery exceeded the bounded socket budget');
          continue;
        }
        client.send(lines.join('\n'), error => {
          if (packets) publicLiveOutcomesTotal.inc({ phase: 'socket_packet', outcome: error ? 'write_failed' : 'written' }, packets);
        });
      }
    },
  });
  wss.once('close', () => { void publicMessages.close(); });

  const unsubscribe = subscribeLive({
    ...pathOptions,
    onLive(messageStr) {
      if (wss.clients.size === 0) return;
      let message: WSMessage;
      try { message = JSON.parse(messageStr) as WSMessage; } catch { return; }
      if (message.type === 'packet' && (message as WSMessage & { journalled?: boolean }).journalled) return;
      if (message.type === 'packet') publicLiveOutcomesTotal.inc({ phase: 'redis_packet', outcome: 'received' });
      if (LOG_WS_PACKETS && message.type === 'packet') {
        console.log('[ws-sub] received packet:', (message.data as LivePacket)?.packetHash);
      }
      publicMessages.enqueue(message, Buffer.byteLength(messageStr));
    },
  });
  wss.once('close', unsubscribe);

  return wss;
}

export async function closeWebSocketServer(wss: WebSocketServer): Promise<void> {
  for (const client of wss.clients) client.close(1001, 'server restart');
  const deadline = Date.now() + 5_000;
  while (wss.clients.size > 0 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  for (const client of wss.clients) client.terminate();
  await new Promise<void>((resolve) => {
    wss.close(() => resolve());
  });
  websocketClients.set(0);
}
