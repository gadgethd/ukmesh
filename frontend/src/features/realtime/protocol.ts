export type WSReadyState = 'connecting' | 'connected' | 'disconnected';
export type WSConnectionState = {
  readyState: WSReadyState;
  lastMessageAt: number | null;
  historyGap: { after: number; resumedAt: number | null } | null;
};

export interface WSMessage {
  type: 'packet' | 'node_update' | 'node_upsert' | 'initial_state' | 'link_update';
  data: unknown;
  ts: number;
  scopeEpoch?: number;
}
