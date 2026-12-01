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
