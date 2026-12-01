import { setTimeout as delay } from 'node:timers/promises';

type Clock = {now: () => number; pause: (ms: number, signal: AbortSignal) => Promise<void>};

/** Each planned burst is eight concurrent reads. Queue overdue bursts in
 * order so lateness remains visible against their original scheduled times. */
export async function runScheduledReadBursts(
  start: number, interval: number, count: number, read: (ordinal: number) => Promise<void>, signal: AbortSignal,
  clock: Clock = {now: () => performance.now(), pause: (ms, signal) => delay(ms, undefined, {signal})},
) {
  for (let slot = 0; slot < count; slot++) {
    signal.throwIfAborted();
    const remaining = start + slot * interval - clock.now();
    if (remaining > 0) await clock.pause(remaining, signal);
    signal.throwIfAborted();
    await read(slot + 1);
  }
}

const transportFailures = new Set(['connection', 'timeout', 'connection-refused', 'reset-new-socket', 'reset-reused-socket']);
const receiptFailures = new Set([...transportFailures, 'http-status', 'invalid-json', 'body-limit', 'incomplete-response']);

export function parseReaderFailure(header: unknown): string | undefined {
  return typeof header === 'string' && transportFailures.has(header) ? header : undefined;
}

/** Both the drain receipt and final report use these route-level aggregates. */
export function summarizeSoakReadLatency(reads: readonly {
  name: string; ms: number; status: number; failureKind: string | null; burstOrdinal: number;
}[]) {
  type Failure = { burstOrdinal: number; status: number; kind: string };
  const routes = new Map<string, { times: number[]; failures: number; firstFailure?: Failure }>();
  for (const read of reads) {
    let route = routes.get(read.name);
    if (!route) {
      route = { times: [], failures: 0 };
      routes.set(read.name, route);
    }
    route.times.push(read.ms);
    if (read.status !== 200 || read.failureKind !== null) {
      route.failures++;
      if (!route.firstFailure) {
        const kind = read.failureKind ?? 'http-status';
        // Preserve correlation across routes without recording messages, URLs or bodies.
        route.firstFailure = { burstOrdinal: read.burstOrdinal, status: read.status, kind: receiptFailures.has(kind) ? kind : 'other' };
      }
    }
  }
  return Array.from(routes, ([name, { times, failures, firstFailure }]) => {
    times.sort((a, b) => a - b);
    const percentile = (fraction: number) => times[Math.ceil(times.length * fraction) - 1]!;
    return { name, requests: times.length, failures, ...(firstFailure && { firstFailure }), p50Ms: percentile(.5),
      p95Ms: percentile(.95), p99Ms: percentile(.99) };
  });
}
