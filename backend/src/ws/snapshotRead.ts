import { setTimeout as delay } from 'node:timers/promises';

/** Retry only pg-pool checkout timeouts, before exposing any snapshot bytes. */
export async function readSnapshotWithRetry<T>(read: () => Promise<T>, signal: AbortSignal): Promise<T> {
  signal.throwIfAborted();
  let stopWaiting: () => void;
  const stopped = new Promise<never>((_, reject) => { stopWaiting = () => reject(signal.reason); });
  signal.addEventListener('abort', stopWaiting!, { once: true });
  try {
    for (let attempt = 0; ; attempt++) {
      signal.throwIfAborted();
      try {
        const result = await Promise.race([stopped, read()]);
        signal.throwIfAborted();
        return result;
      } catch (error) {
        signal.throwIfAborted();
        if (attempt >= 2 || !(error instanceof Error) ||
            (error.message !== 'Connection terminated due to connection timeout' &&
             error.message !== 'timeout exceeded when trying to connect')) throw error;
        await delay(attempt === 0 ? 250 : 1_000, undefined, { signal });
      }
    }
  } finally {
    signal.removeEventListener('abort', stopWaiting!);
  }
}
