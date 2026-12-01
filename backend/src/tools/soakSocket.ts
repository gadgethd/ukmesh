import WebSocket from 'ws';
import { INITIAL_STATE_COLUMNS_FORMAT, INITIAL_STATE_FORMAT_PARAMETER } from '../contracts/initialStateColumns.generated.js';
import type { RawData } from 'ws';
import path from 'node:path';
import { pairedReplayPackets } from './replaySampleMqtt.js';
import { readGzipCsv, rowObject } from './sampleData.js';

export type SoakSocketScope = { network: 'ukmesh'; observer: string | null; ackRows: number };

function soakObserver(receiver: string | undefined, network: string | undefined, observer: string | null): string {
  if (!receiver || !/^[a-f0-9]{64}$/i.test(receiver)) throw new Error('ACK socket scope requires a valid receiver on every row');
  if (network !== 'ukmesh') throw new Error('ACK socket scope requires ukmesh on every row');
  const normalized = receiver.toLowerCase();
  if (observer !== null && observer !== normalized) throw new Error('ACK socket scope requires the same receiver on every row');
  return normalized;
}

export function indexReplayHashes(hashes: readonly string[]): ReadonlyMap<string, number> {
  const ordinals = new Map<string, number>();
  for (let i = 0; i < hashes.length; i++) ordinals.set(hashes[i]!, i);
  return ordinals;
}

/** Validate the whole ACK cohort before publication and retain only its hashes and scope. */
export async function readReplayInput(directory: string, count: number, paired: boolean) {
  if (!Number.isSafeInteger(count) || count < 1) throw new Error('ACK socket scope requires a positive row count');
  const hashes: string[] = [];
  let observer: string | null = null;
  if (paired) {
    for await (const { row } of pairedReplayPackets(directory, count)) {
      hashes.push(row['packet_hash']!);
      observer = soakObserver(row['rx_node_id'], row['network'], observer);
    }
  } else {
    const table = await readGzipCsv(path.join(directory, 'packets.csv.gz'));
    for (const row of table.rows) hashes.push(rowObject(table.headers, row)['packet_hash']!);
  }
  const expected = indexReplayHashes(hashes);
  if (hashes.length !== count || expected.size !== count) throw new Error('fixture must contain exactly the requested distinct hashes');
  const socketScope: SoakSocketScope = { network: 'ukmesh', observer, ackRows: count };
  return { hashes, expected, socketScope };
}

/** The public wire may carry several logical events in one WebSocket message. */
export class SoakPacketReceipts {
  private readonly received: Uint8Array;
  size = 0;
  duplicates = 0;
  outOfOrder = 0;

  constructor(private readonly expected: ReadonlyMap<string, number>) {
    this.received = new Uint8Array(expected.size);
  }

  has(hash: string): boolean {
    const ordinal = this.expected.get(hash);
    return ordinal !== undefined && this.received[ordinal] === 1;
  }

  receive(bytes: RawData): void {
    for (const line of bytes.toString().split('\n').filter(Boolean)) {
      const message = JSON.parse(line);
      if (message.type === 'packet') this.receiveHash(message.data?.packetHash);
    }
  }

  receiveHash(hash: unknown): void {
    if (typeof hash !== 'string') return;
    const ordinal = this.expected.get(hash);
    if (ordinal === undefined) return;
    if (this.received[ordinal]) { this.duplicates++; return; }
    if (ordinal !== this.size) this.outOfOrder++;
    this.received[ordinal] = 1;
    this.size++;
  }
}

export function soakSocketUrl(base: URL, scope: SoakSocketScope): URL {
  const socket=new URL('/ws?network='+scope.network,base);socket.protocol='ws:';
  if (scope.observer !== null) socket.searchParams.set('observer',scope.observer);
  return socket;
}

export function socketCloseDetails(code: unknown, reason: unknown) {
  const bytes=Buffer.isBuffer(reason)?reason:typeof reason==='string'?Buffer.from(reason):Buffer.alloc(0);
  return {code:typeof code==='number'&&Number.isSafeInteger(code)?code:null,reason:bytes.subarray(0,256).toString('utf8')};
}

export function socketFailureDetails(error: unknown) {
  if (!error || typeof error!=='object' || !('webSocketClose' in error)) return {};
  const value=error.webSocketClose;
  if (!value || typeof value!=='object' || !('code' in value) || !('reason' in value)) return {};
  return {webSocketClose:socketCloseDetails(value.code,value.reason)};
}

/** Subscription authorization and the initial snapshot finish after WS open. */
export function waitForInitialState(socket: Pick<WebSocket, 'on' | 'off'>, timeoutMs = 15000): Promise<void> {
  return new Promise((resolve, reject) => {
    const finish = (error?: Error) => {
      clearTimeout(timer);
      socket.off('message', message); socket.off('error', failed); socket.off('close', closed);
      if (error) reject(error); else resolve();
    };
    const message = (bytes: RawData) => {
      try {
        if (bytes.toString().split('\n').filter(Boolean).some(line => JSON.parse(line).type === 'initial_state')) finish();
      } catch { finish(new Error('WebSocket initial state was not valid JSON')); }
    };
    const failed = (error: Error) => finish(error);
    const closed = (code: number, reason: Buffer) => {
      const detail=socketCloseDetails(code,reason);
      finish(Object.assign(new Error(`WebSocket closed before its initial state (code ${detail.code ?? 'unknown'}: ${detail.reason})`),
        {webSocketClose:detail}));
    };
    const timer = setTimeout(() => finish(new Error('WebSocket initial state deadline exceeded')), timeoutMs);
    socket.on('message', message); socket.on('error', failed); socket.on('close', closed);
  });
}


/** Each advert has one observation. A channel message has two receivers and
 * repeats once at the first receiver. The broker status event is separate. */
export function auxiliarySocketObservations(traffic?: {
  ukmeshHashes: readonly string[]; channelHashes: readonly string[]; observerIds: readonly string[];
}): ReadonlyMap<string, ReadonlySet<string>> {
  const result = new Map<string, ReadonlySet<string>>();
  if (!traffic) return result;
  const channels = new Set(traffic.channelHashes);
  for (const hash of traffic.ukmeshHashes) {
    const receivers = channels.has(hash) ? traffic.observerIds : traffic.observerIds.slice(0, 1);
    result.set(hash, new Set(receivers.map(id => id.toLowerCase())));
  }
  return result;
}

export type PublicSocketFormat = 'legacy' | typeof INITIAL_STATE_COLUMNS_FORMAT;

/** Exercise the network-wide subscription through a real transport break. The
 * cursor advances after processing each event, including inside NDJSON frames. */
export function resumingPublicSocket(
  base: URL, expected: ReadonlyMap<string, number>, format: PublicSocketFormat, interruptAfter: number,
  auxiliary: ReadonlyMap<string, ReadonlySet<string>>, onComplete?: () => void, offlineMs = 1500,
) {
  const receipts = new SoakPacketReceipts(expected);
  const auxiliaryExpected = [...auxiliary.values()].reduce((total, receivers) => total + receivers.size, 0);
  const seenAuxiliary = new Set<string>();
  let auxiliaryDuplicates = 0;
  const complete = () => receipts.size === expected.size && seenAuxiliary.size === auxiliaryExpected;
  let active: WebSocket | undefined;
  let retry: NodeJS.Timeout | undefined;
  let stopped = false, interrupted = false;
  let snapshots = 0, errors = 0, unexpectedCloses = 0;
  let cursor: string | undefined;

  const connect = async () => {
    const url = soakSocketUrl(base, {network: 'ukmesh', observer: null, ackRows: expected.size});
    url.searchParams.set('packet_cursor', '1');
    if (format === INITIAL_STATE_COLUMNS_FORMAT) url.searchParams.set(INITIAL_STATE_FORMAT_PARAMETER, format);
    if (cursor !== undefined) url.searchParams.set('cursor', cursor);
    const client = new WebSocket(url, {origin: 'http://127.0.0.1:5173'});
    active = client;
    let intentionalClose = false;
    client.on('error', () => { if (!stopped) errors++; });
    client.on('close', () => {
      if (stopped) return;
      if (!intentionalClose) { unexpectedCloses++; return; }
      retry = setTimeout(() => {
        void connect().catch(() => { if (!stopped) errors++; });
      }, offlineMs);
    });
    client.on('message', bytes => {
      if (stopped || intentionalClose) return;
      try {
        for (const line of bytes.toString().split('\n').filter(Boolean)) {
          const event = JSON.parse(line);
          if (event.type !== 'packet' && event.type !== 'initial_state') continue;
          if (typeof event.cursor !== 'string' || !/^\d+$/.test(event.cursor)) {
            errors++; continue;
          }
          if (event.type === 'initial_state') {
            if ((event.format ?? 'legacy') !== format || (cursor !== undefined && event.cursor !== cursor)) errors++;
            snapshots++;
          } else {
            if (cursor !== undefined && BigInt(event.cursor) <= BigInt(cursor)) errors++;
            const hash = event.data?.packetHash;
            receipts.receiveHash(hash);
            const receivers = auxiliary.get(hash);
            if (receivers) {
              const receiver = String(event.data?.rxNodeId ?? '').toLowerCase();
              const observation = hash + '/' + receiver;
              if (!receivers.has(receiver)) errors++;
              else if (seenAuxiliary.has(observation)) auxiliaryDuplicates++;
              else seenAuxiliary.add(observation);
            }
            if (complete()) onComplete?.();
          }
          cursor = event.cursor;
          if (!interrupted && receipts.size >= interruptAfter) {
            interrupted = intentionalClose = true;
            client.terminate();
            return;
          }
        }
      } catch { errors++; }
    });
    await waitForInitialState(client, 30_000);
  };

  return {
    connect,
    get received() { return receipts.size; },
    get complete() { return complete(); },
    snapshot() {
      const received = receipts.size, missing = expected.size - received;
      return { format, received, missing, duplicates: receipts.duplicates, outOfOrder: receipts.outOfOrder,
        auxiliaryExpected, auxiliaryReceived: seenAuxiliary.size, auxiliaryDuplicates,
        snapshots, interrupted, errors, unexpectedCloses,
        passed: complete() && auxiliaryDuplicates === 0 && snapshots === 2 && interrupted && errors === 0 && unexpectedCloses === 0
          && receipts.duplicates === 0 && receipts.outOfOrder === 0 };
    },
    stop() {
      stopped = true;
      clearTimeout(retry);
      active?.terminate();
    },
  };
}
