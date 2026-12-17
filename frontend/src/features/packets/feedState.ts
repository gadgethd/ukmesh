import type { WSReadyState } from '../realtime/protocol.js';

export type FeedConnectionStatus =
  | 'live'
  | 'connected-quiet'
  | 'reconnecting'
  | 'offline-cached'
  | 'offline';

export function feedConnectionStatus(
  readyState: WSReadyState,
  lastMessageAt: number | null,
  hasCachedPackets: boolean,
  now = Date.now(),
): FeedConnectionStatus {
  if (readyState === 'connected') {
    return lastMessageAt !== null && now - lastMessageAt < 60_000
      ? 'live'
      : 'connected-quiet';
  }
  if (readyState === 'connecting') return 'reconnecting';
  return hasCachedPackets ? 'offline-cached' : 'offline';
}

export function feedConnectionLabel(status: FeedConnectionStatus): string {
  if (status === 'live') return 'Live';
  if (status === 'connected-quiet') return 'Connected · quiet';
  if (status === 'reconnecting') return 'Reconnecting…';
  if (status === 'offline-cached') return 'Offline · cached data';
  return 'Offline';
}
