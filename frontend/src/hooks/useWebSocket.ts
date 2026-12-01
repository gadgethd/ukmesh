import type { WSReadyState, WSConnectionState, WSMessage } from '../features/realtime/protocol.js';
import { useEffect, useLayoutEffect, useMemo, useState } from 'react';
import type { ApiScope } from '../utils/api.js';
import { createMessageTimestampPublisher } from '../utils/messageTimestamp.js';
import { POLLING } from '../config/polling.js';
import { useCommittedRef } from './useCommittedRef.js';
import { INITIAL_STATE_COLUMNS_FORMAT, INITIAL_STATE_FORMAT_PARAMETER, decodeInitialStateMessage } from '../contracts/initialStateColumns.generated.js';

type MessageHandler = (msg: WSMessage) => void;
type ConnectionOwner = {
  active: boolean;
  socket: WebSocket | null;
  timer: ReturnType<typeof setTimeout> | null;
  timestamps: ReturnType<typeof createMessageTimestampPublisher> | null;
  retryDelay: number;
  scope: ApiScope;
  scopeEpoch: number;
  cursor?: string;
  cursorAppliedAt?: number;
  enabled: boolean;
};

function stopConnection(owner: ConnectionOwner) {
  if (owner.timer !== null) clearTimeout(owner.timer);
  owner.timer = null;
  owner.timestamps?.stop();
  owner.timestamps = null;
  const socket = owner.socket;
  owner.socket = null;
  socket?.close();
}

export function useWebSocket(onMessage: MessageHandler, scope: ApiScope = {}, scopeEpoch = 0, enabled = true) {
  const [readyState, setReadyState] = useState<WSReadyState>('connecting');
  const [lastMessageAt, setLastMessageAt] = useState<number | null>(null);
  const [gap, setGap] = useState<{ owner: ConnectionOwner; value: NonNullable<WSConnectionState['historyGap']> } | null>(null);
  const handlerRef = useCommittedRef(onMessage);
  const owner = useMemo<ConnectionOwner>(() => ({
    active: false,
    socket: null,
    timer: null,
    timestamps: null,
    retryDelay: 3000,
    scope: { network: scope.network, observer: scope.observer, region: scope.region },
    scopeEpoch,
    enabled,
  }), [scope.network, scope.observer, scope.region, scopeEpoch, enabled]);

  useLayoutEffect(() => {
    owner.active = true;
    return () => {
      owner.active = false;
      stopConnection(owner);
    };
  }, [owner]);

  useEffect(() => {
    setLastMessageAt(null);
    setGap(null);
    function connect() {
      if (!owner.enabled || !owner.active) return;
      if (owner.timer !== null) clearTimeout(owner.timer);
      owner.timer = null;
      if (owner.socket?.readyState === WebSocket.OPEN || owner.socket?.readyState === WebSocket.CONNECTING) return;

      const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      const params = new URLSearchParams();
      params.set(INITIAL_STATE_FORMAT_PARAMETER, INITIAL_STATE_COLUMNS_FORMAT);
      params.set('packet_cursor', '1');
      if (owner.cursor) params.set('cursor', owner.cursor);
      if (owner.scope.network) params.set('network', owner.scope.network);
      if (owner.scope.observer) params.set('observer', owner.scope.observer);
      if (owner.scope.region) params.set('region', owner.scope.region);
      const query = params.toString();
      const ws = new WebSocket(`${protocol}//${window.location.host}/ws${query ? `?${query}` : ''}`);
      const isCurrent = () => owner.active && owner.socket === ws;
      owner.timestamps?.stop();
      const timestamps = createMessageTimestampPublisher(timestamp => {
        if (isCurrent()) setLastMessageAt(timestamp);
      }, { intervalMs: POLLING.socketStatus });
      owner.timestamps = timestamps;
      owner.socket = ws;
      setReadyState('connecting');

      ws.onopen = () => {
        if (!isCurrent()) return;
        setReadyState('connected');
        owner.retryDelay = 3000;
      };
      ws.onmessage = (event: MessageEvent<string>) => {
        if (!isCurrent()) return;
        try {
          const raw = String(event.data ?? '');
          const lines = raw.includes('\n') ? raw.split('\n').filter(Boolean) : [raw];
          for (const line of lines) {
            if (!isCurrent()) return;
            const parsed: unknown = JSON.parse(line);
            let decoded: unknown;
            try { decoded = decodeInitialStateMessage(parsed); }
            catch {
              // A malformed declared bootstrap cannot initialize the coordinator.
              // Reconnect instead of retaining live events behind it indefinitely.
              ws.close(1002, 'invalid initial state');
              return;
            }
            const msg = { ...(decoded as WSMessage), scopeEpoch: owner.scopeEpoch };
            timestamps.record(Date.now());
            handlerRef.current(msg);
            const cursor = (parsed as { cursor?: unknown })?.cursor;
            if ((msg.type === 'packet' || msg.type === 'initial_state') && typeof cursor === 'string'
              && /^(0|[1-9][0-9]{0,18})$/.test(cursor)) {
              owner.cursor = cursor;
              owner.cursorAppliedAt = Date.now();
              if (msg.type === 'initial_state') {
                const resumedAt = owner.cursorAppliedAt;
                setGap(previous => previous?.owner === owner && previous.value.resumedAt === null
                  ? { owner, value: { ...previous.value, resumedAt } } : previous);
              }
            }
          }
        } catch {
          // Resume from the last application event the handler completed.
          ws.close(1002, 'invalid live event');
        }
      };
      ws.onclose = event => {
        if (!isCurrent()) return;
        if (event?.code === 4009) {
          const after = owner.cursorAppliedAt ?? Date.now();
          delete owner.cursor;
          setGap(previous => previous?.owner === owner && previous.value.resumedAt === null
            ? previous : { owner, value: { after, resumedAt: null } });
        }
        timestamps.flush();
        timestamps.stop();
        owner.timestamps = null;
        owner.socket = null;
        setReadyState('disconnected');
        const jitter = Math.random() * 1000;
        const delay = owner.retryDelay + jitter;
        owner.retryDelay = Math.min(15000, owner.retryDelay * 1.5);
        owner.timer = setTimeout(connect, delay);
      };
      ws.onerror = () => { if (isCurrent()) ws.close(); };
    }
    connect();
  }, [owner]);

  return { readyState, lastMessageAt, historyGap: gap?.owner === owner ? gap.value : null } satisfies WSConnectionState;
}
