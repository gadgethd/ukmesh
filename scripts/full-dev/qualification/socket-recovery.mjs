import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';

const require = createRequire(new URL('../../../backend/package.json', import.meta.url));
const { WebSocket } = require('ws');

export async function verifyPublicReplay(base, { cursor, events, previous = [] }, { timeout = 25_000, settle = 350 } = {}) {
  if (!events.length || new Set(events.map(event => event.id)).size !== events.length) {
    throw new Error('distinct public socket identities required');
  }
  const expected = new Set(events.map(event => event.id));
  const previouslyDelivered = new Set(previous.map(event => event.id));
  const sessions = new AbortController();
  async function receive(format) {
    const url = new URL('/ws', base);
    url.search = new URLSearchParams({ network: 'ukmesh', packet_cursor: '1', initial_state: 'resume', cursor }).toString();
    if (format === 'columns-v1') url.searchParams.set('initial_state_format', format);
    const socket = new WebSocket(url, { origin: 'http://127.0.0.1:5173', handshakeTimeout: 5000 });
    let quiet;
    try {
      await new Promise((resolve, reject) => {
        let acknowledged = false;
        let delivered = 0;
        const fail = () => reject(new Error('public socket replay incomplete or out of order'));
        sessions.signal.addEventListener('abort', fail, { once: true });
        socket.once('error', fail);
        socket.once('close', fail);
        socket.on('message', raw => {
          try {
            for (const line of raw.toString().split('\n')) {
              const frame = JSON.parse(line);
              if (frame.type === 'packet_resume') {
                const acknowledgment = format === 'legacy' ? undefined : format;
                if (acknowledged || frame.cursor !== cursor || frame.format !== acknowledgment) return fail();
                acknowledged = true;
              }
              if (frame.type !== 'packet') continue;
              if (previouslyDelivered.has(frame.data?.id)) return fail();
              if (!expected.has(frame.data?.id)) continue;
              const next = events[delivered];
              if (!acknowledged || next?.id !== frame.data.id || next.cursor !== frame.cursor) return fail();
              delivered++;
              if (delivered === events.length) quiet = setTimeout(resolve, settle);
            }
          } catch { fail(); }
        });
      });
      return { format, received: events.length, duplicates: 0, missing: 0, out_of_order: 0 };
    } finally {
      clearTimeout(quiet);
      socket.terminate();
    }
  }
  const deadline = setTimeout(() => sessions.abort(), timeout);
  try {
    return await Promise.all(['legacy', 'columns-v1'].map(receive));
  } finally {
    clearTimeout(deadline);
    sessions.abort();
  }
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  try {
    const request = JSON.parse(await readFile(process.argv[2], 'utf8'));
    const formats = await verifyPublicReplay('ws://127.0.0.1:3100', request);
    console.log(JSON.stringify({ passed: true, formats }));
  } catch {
    console.error('Public socket recovery proof failed');
    process.exitCode = 1;
  }
}
