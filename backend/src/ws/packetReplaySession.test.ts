import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import { WebSocket } from 'ws';
import type { WSMessage } from '../types/index.js';
import { attachPacketReplay } from './packetReplaySession.js';
import { WS_MAX_BUFFERED_BYTES } from './socketSettings.js';

class TestSocket extends EventEmitter {
  readyState = WebSocket.OPEN;
  bufferedAmount = 0;
  frames: string[] = [];
  closeCode: number | undefined;
  writesFail = false;
  terminated = false;

  send(frame: string, done: (error?: Error) => void) {
    this.frames.push(frame);
    done(this.writesFail ? new Error('transport interrupted') : undefined);
  }

  close(code: number) { this.closeCode = code; }
  terminate() { this.terminated = true; }
}

for (const format of ['legacy', 'columns-v1'] as const) {
  test(`${format} replays authorized journal identities in order from a replacement socket`, () => {
    const packet = (id: string, cursor: string, network = 'ukmesh'): WSMessage => ({
      type: 'packet', cursor, ts: Date.now(), data: { id, network },
    });
    const before = packet('durable-before', '41');
    const after = packet('durable-after', '43');
    const otherNetwork = packet('separate-network', '42', 'test');
    const readers = new Map<object, { cursor: string; send: (entries: WSMessage[]) => boolean; reset: () => void }>();
    const journal = {
      add(cursor: string, send: (entries: WSMessage[]) => boolean, reset: () => void) {
        const key = {};
        readers.set(key, { cursor, send, reset });
        return () => { readers.delete(key); };
      },
    };
    const connect = (cursor: string) => {
      const socket = new TestSocket();
      attachPacketReplay(socket as unknown as WebSocket, journal, cursor, { network: 'ukmesh', nodeIds: new Set() }, format);
      assert.equal(readers.size, 1);
      return { socket, reader: [...readers.values()][0]! };
    };
    const first = connect('40');
    first.socket.bufferedAmount = WS_MAX_BUFFERED_BYTES + 1;
    assert.equal(first.reader.send([before]), false);
    assert.deepEqual(first.socket.frames, []);
    first.socket.bufferedAmount = 0;
    assert.equal(first.reader.send([before]), true);
    assert.deepEqual(JSON.parse(first.socket.frames[0]!), before);
    first.socket.emit('close');
    assert.equal(readers.size, 0);

    const replacement = connect(before.cursor!);
    assert.equal(replacement.reader.cursor, '41');
    assert.equal(replacement.reader.send([otherNetwork, after]), true);
    assert.deepEqual(JSON.parse(replacement.socket.frames[0]!), after);
    replacement.reader.reset();
    assert.equal(replacement.socket.closeCode, 4009);
    replacement.socket.emit('close');
    assert.equal(readers.size, 0);

    const retry = connect('40');
    retry.socket.writesFail = true;
    retry.reader.send([before]);
    assert.equal(retry.socket.terminated, true);
  });
}
