import { WebSocket } from 'ws';
import { publicLiveOutcomesTotal, websocketCursorResets, websocketPacketDeliveryAge } from '../metrics/websocket.js';
import type { createPacketJournal } from './packetJournal.js';
import { type ClientScope, shouldSendMessage, trackScopedNodes } from './clientScope.js';
import { WS_MAX_BUFFERED_BYTES, WS_MAX_QUEUE_BYTES } from './socketSettings.js';

export type PublicSocketFormat = 'legacy' | 'columns-v1';

export function closeExpiredPacketCursor(ws: WebSocket, format: PublicSocketFormat): void {
  websocketCursorResets.inc({ format });
  ws.close(4009, 'packet cursor expired; refresh snapshot');
}

export function attachPacketReplay(
  ws: WebSocket,
  journal: Pick<ReturnType<typeof createPacketJournal>, 'add'>,
  cursor: string,
  scope: ClientScope,
  format: PublicSocketFormat,
): void {
  const remove = journal.add(cursor, messages => {
    if (ws.readyState !== WebSocket.OPEN || ws.bufferedAmount > WS_MAX_BUFFERED_BYTES) return false;
    const lines: string[] = [];
    let bytes = 0;
    let oldestPacketTime: number | undefined;
    const send = () => {
      if (!lines.length) return;
      const count = lines.length;
      const batchStart = oldestPacketTime;
      ws.send(lines.join('\n'), error => {
        publicLiveOutcomesTotal.inc({ phase: 'socket_packet', outcome: error ? 'write_failed' : 'written' }, count);
        if (error) ws.terminate();
        else if (batchStart !== undefined) {
          websocketPacketDeliveryAge.observe({ format }, Math.max(0, Date.now() - batchStart) / 1000);
        }
      });
      lines.length = 0;
      bytes = 0;
      oldestPacketTime = undefined;
    };
    for (const message of messages) {
      if (!shouldSendMessage(message, scope)) continue;
      trackScopedNodes(message, scope);
      const line = JSON.stringify(message);
      const length = Buffer.byteLength(line) + 1;
      if (bytes + length > WS_MAX_QUEUE_BYTES) send();
      lines.push(line);
      bytes += length;
      if (Number.isFinite(message.ts)) {
        oldestPacketTime = Math.min(oldestPacketTime ?? message.ts, message.ts);
      }
    }
    send();
    return true;
  }, () => closeExpiredPacketCursor(ws, format));
  ws.once('close', remove);
}
