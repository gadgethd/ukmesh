import WebSocket from 'ws';
import { INITIAL_STATE_COLUMNS_FORMAT, INITIAL_STATE_FORMAT_PARAMETER } from '../contracts/initialStateColumns.generated.js';
import type { RawData } from 'ws';
import path from 'node:path';
import { pairedReplayPackets } from './replaySampleMqtt.js';
import { gzipCsvRecords } from './sampleData.js';

export type SoakSocketScope = { network: 'ukmesh'; observer: string | null; ackRows: number };

function soakObserver(receiver: string | undefined, network: string | undefined, observer: string | null): string {
  if (!receiver || !/^[a-f0-9]{64}$/i.test(receiver)) throw new Error('ACK socket scope requires a valid receiver on every row');
  if (network !== 'ukmesh') throw new Error('ACK socket scope requires ukmesh on every row');
  const normalized = receiver.toLowerCase();
  if (observer !== null && observer !== normalized) throw new Error('ACK socket scope requires the same receiver on every row');
  return normalized;
}

// One sorted ordinal per distinct hash. The published order stays in the original
// array and lookups compare the entire identity, including case.
class ReplayHashIndex implements ReadonlyMap<string, number> {
  readonly #hashes: readonly string[];
  readonly #sorted: Uint32Array;
  constructor(hashes: readonly string[]) {
    this.#hashes = Object.isFrozen(hashes) ? hashes : Object.freeze([...hashes]);
    this.#sorted = Uint32Array.from(hashes.keys());
    this.#sorted.sort((a, b) => hashes[a]! < hashes[b]! ? -1 : hashes[a]! > hashes[b]! ? 1 : 0);
    for (let i = 1; i < this.#sorted.length; i++) {
      if (hashes[this.#sorted[i]!] === hashes[this.#sorted[i - 1]!]) throw new Error('fixture must contain distinct hashes');
    }
  }
  get size() { return this.#hashes.length; }
  get(hash: string): number | undefined {
    let low = 0, high = this.size;
    while (low < high) {
      const mid = (low + high) >>> 1;
      const ordinal = this.#sorted[mid]!;
      const candidate = this.#hashes[ordinal]!;
      if (candidate === hash) return ordinal;
      if (candidate < hash) low = mid + 1;
      else high = mid;
    }
    return undefined;
  }
  has(hash: string) { return this.get(hash) !== undefined; }
  keys() { return this.#hashes.values(); }
  values() { return this.#hashes.keys(); }
  *entries(): MapIterator<[string, number]> {
    for (const [i, hash] of this.#hashes.entries()) yield [hash, i];
  }
  [Symbol.iterator]() { return this.entries(); }
  forEach(callback: (value: number, key: string, map: ReadonlyMap<string, number>) => void, thisArg?: unknown) {
    for (const [i, hash] of this.#hashes.entries()) callback.call(thisArg, i, hash, this);
  }
}

export function indexReplayHashes(hashes: readonly string[]): ReadonlyMap<string, number> {
  return new ReplayHashIndex(hashes);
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
    let hashColumn: number | undefined;
    for await (const row of gzipCsvRecords(path.join(directory, 'packets.csv.gz'))) {
      if (hashColumn === undefined) {
        hashColumn = row.indexOf('packet_hash');
        if (hashColumn < 0) throw new Error('fixture requires packet_hash');
      } else hashes.push(row[hashColumn]!);
    }
  }
  const expected = indexReplayHashes(Object.freeze(hashes));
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
    this.received = new Uint8Array(Math.ceil(expected.size / 8));
  }

  has(hash: string): boolean {
    const ordinal = this.expected.get(hash);
    return ordinal !== undefined && (this.received[ordinal >>> 3]! & (1 << (ordinal & 7))) !== 0;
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
    const byte = ordinal >>> 3, mask = 1 << (ordinal & 7);
    if ((this.received[byte]! & mask) !== 0) { this.duplicates++; return; }
    if (ordinal !== this.size) this.outOfOrder++;
    this.received[byte] |= mask;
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

/** Subscription readiness comes from a real snapshot or journal resume acknowledgment. */
export function waitForInitialState(socket: Pick<WebSocket, 'on' | 'off'>, timeoutMs = 15000,
  expected: 'initial_state' | 'packet_resume' = 'initial_state'): Promise<void> {
  const description = expected === 'initial_state' ? 'initial state' : 'packet resume';
  return new Promise((resolve, reject) => {
    const finish = (error?: Error) => {
      clearTimeout(timer);
      socket.off('message', message); socket.off('error', failed); socket.off('close', closed);
      if (error) reject(error); else resolve();
    };
    const message = (bytes: RawData) => {
      try {
        if (bytes.toString().split('\n').filter(Boolean).some(line => JSON.parse(line).type === expected)) finish();
      } catch { finish(new Error('WebSocket readiness frame was not valid JSON')); }
    };
    const failed = (error: Error) => finish(error);
    const closed = (code: number, reason: Buffer) => {
      const detail=socketCloseDetails(code,reason);
      finish(Object.assign(new Error(`WebSocket closed before its ${description} (code ${detail.code ?? 'unknown'}: ${detail.reason})`),
        {webSocketClose:detail}));
    };
    const timer = setTimeout(() => finish(new Error(`WebSocket ${description} deadline exceeded`)), timeoutMs);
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

/** Give each expected (hash, receiver) pair an ordinal once for both public clients. */
export function auxiliaryObservationIndex(observations: ReadonlyMap<string, ReadonlySet<string>>) {
  let size = 0;
  const byHash = new Map<string, Map<string, number>>();
  for (const [hash, receivers] of observations) {
    const ordinals = new Map<string, number>();
    for (const receiver of receivers) ordinals.set(receiver, size++);
    byHash.set(hash, ordinals);
  }
  return Object.freeze({ size, ordinal(hash: string, receiver: string) {
    const matches = byHash.get(hash);
    return matches ? matches.get(receiver) ?? -1 : undefined;
  } });
}

export type PublicSocketFormat = 'legacy' | typeof INITIAL_STATE_COLUMNS_FORMAT;

/** Exercise the network-wide subscription through a real transport break. The
 * cursor advances after processing each event, including inside NDJSON frames. */
export function resumingPublicSocket(
  base: URL, expected: ReadonlyMap<string, number>, format: PublicSocketFormat, interruptAfter: number,
  auxiliary: ReadonlyMap<string, ReadonlySet<string>> | ReturnType<typeof auxiliaryObservationIndex>, onComplete?: () => void, offlineMs = 1500,
) {
  const receipts = new SoakPacketReceipts(expected);
  const index = 'ordinal' in auxiliary ? auxiliary : auxiliaryObservationIndex(auxiliary);
  const auxiliaryExpected = index.size;
  const seenAuxiliary = new Uint8Array(Math.ceil(index.size / 8));
  let auxiliaryReceived = 0, auxiliaryDuplicates = 0;
  const complete = () => receipts.size === expected.size && auxiliaryReceived === auxiliaryExpected;
  let active: WebSocket | undefined;
  let retry: NodeJS.Timeout | undefined;
  let stopped = false, interrupted = false;
  let snapshots = 0, resumes = 0, errors = 0, unexpectedCloses = 0;
  let cursor: string | undefined;

  const connect = async () => {
    const url = soakSocketUrl(base, {network: 'ukmesh', observer: null, ackRows: expected.size});
    url.searchParams.set('packet_cursor', '1');
    if (format === INITIAL_STATE_COLUMNS_FORMAT) url.searchParams.set(INITIAL_STATE_FORMAT_PARAMETER, format);
    const requestedCursor = cursor;
    if (requestedCursor !== undefined) {
      url.searchParams.set('cursor', requestedCursor);
      url.searchParams.set('initial_state', 'resume');
    }
    const client = new WebSocket(url, {origin: 'http://127.0.0.1:5173'});
    active = client;
    let intentionalClose = false, ready = false;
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
          if (event.type !== 'packet' && event.type !== 'initial_state' && event.type !== 'packet_resume') continue;
          if (typeof event.cursor !== 'string' || !/^\d+$/.test(event.cursor)) {
            errors++; continue;
          }
          if (event.type === 'initial_state' || event.type === 'packet_resume') {
            const resume = event.type === 'packet_resume';
            if (ready || (event.format ?? 'legacy') !== format || resume !== (requestedCursor !== undefined)
                || (resume && event.cursor !== requestedCursor)) {
              errors++;
              continue;
            }
            ready = true;
            if (resume) resumes++;
            else snapshots++;
          } else {
            if (!ready) {
              errors++;
              continue;
            }
            if (cursor !== undefined && BigInt(event.cursor) <= BigInt(cursor)) errors++;
            const hash = event.data?.packetHash;
            receipts.receiveHash(hash);
            const ordinal = index.ordinal(hash, String(event.data?.rxNodeId ?? '').toLowerCase());
            if (ordinal === -1) errors++;
            else if (ordinal !== undefined) {
              const byte = ordinal >>> 3, mask = 1 << (ordinal & 7);
              if ((seenAuxiliary[byte]! & mask) !== 0) auxiliaryDuplicates++;
              else { seenAuxiliary[byte] |= mask; auxiliaryReceived++; }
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
    await waitForInitialState(client, 30_000, requestedCursor === undefined ? 'initial_state' : 'packet_resume');
  };

  return {
    connect,
    get received() { return receipts.size; },
    get complete() { return complete(); },
    snapshot() {
      const received = receipts.size, missing = expected.size - received;
      return { format, received, missing, duplicates: receipts.duplicates, outOfOrder: receipts.outOfOrder,
        auxiliaryExpected, auxiliaryReceived, auxiliaryDuplicates,
        snapshots, resumes, interrupted, errors, unexpectedCloses,
        passed: complete() && auxiliaryDuplicates === 0 && snapshots === 1 && resumes === 1 && interrupted && errors === 0 && unexpectedCloses === 0
          && receipts.duplicates === 0 && receipts.outOfOrder === 0 };
    },
    stop() {
      stopped = true;
      clearTimeout(retry);
      active?.terminate();
    },
  };
}
