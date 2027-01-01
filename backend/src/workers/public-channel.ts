import 'node:process';
import os from 'node:os';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { loadPublicChannelConfig, type PublicChannelConfig } from '../spam/publicChannelConfig.js';
import { PublicChannelStore } from '../spam/publicChannelStore.js';
import { runPublicChannelWorkerSlice, syncPublicChannelLists } from '../spam/publicChannelWorker.js';

// ---------------------------------------------------------------------------
// Bounded background worker for Spam Watch public-channel verification.
//
// Compose gives this container strict cpus/memory/blkio limits; the loop also
// runs one cooperative time slice per interval and sleeps between slices.
// It never touches PostgreSQL, packet plaintext or the website channel registry.
// ---------------------------------------------------------------------------

export interface WorkerLoopOptions {
  config?: PublicChannelConfig;
  sleep?: (ms: number) => Promise<void>;
  signal?: AbortSignal;
  log?: (line: string) => void;
}

export async function runPublicChannelWorker(options: WorkerLoopOptions = {}): Promise<void> {
  const config = options.config ?? loadPublicChannelConfig();
  const sleep = options.sleep ?? ((ms: number) => delay(ms));
  const log = options.log ?? ((line: string) => console.log(line));
  if (process.platform === 'linux' && config.workerNice > 0) {
    try { os.setPriority(0, config.workerNice); } catch { /* niceness is best effort */ }
  }
  const store = PublicChannelStore.open(config);
  let lastRefreshAt = 0;
  let lastErrorLogAt = 0;
  let lastProgressLogAt = 0;
  let stopping = options.signal?.aborted === true;
  const stop = () => { stopping = true; };
  if (!stopping) {
    if (options.signal) options.signal.addEventListener('abort', stop, { once: true });
    else {
      process.once('SIGTERM', stop);
      process.once('SIGINT', stop);
    }
  }
  try {
    log(`[spam-public-channel] worker started db=${config.dbPath} slice=${config.workerCpuSliceMs}ms ` +
      `maxRows=${config.workerMaxRowsPerSlice} interval=${config.workerIntervalMs}ms`);
    while (!stopping) {
      const now = Date.now();
      if (now - lastRefreshAt >= config.listRefreshMs || lastRefreshAt === 0) {
        lastRefreshAt = now;
        const refresh = syncPublicChannelLists(store, config, now);
        if (refresh.changed > 0) {
          log(`[spam-public-channel] imported ${refresh.changed} changed list source(s) (${refresh.imported} checked)`);
        }
        if (refresh.errors.length > 0 && now - lastErrorLogAt >= 60_000) {
          lastErrorLogAt = now;
          log(`[spam-public-channel] list refresh error: ${refresh.errors[0]}`);
        }
      }
      let stats: ReturnType<typeof runPublicChannelWorkerSlice> | undefined;
      try {
        stats = runPublicChannelWorkerSlice(store, config);
      } catch (error) {
        if (now - lastErrorLogAt >= 60_000) {
          lastErrorLogAt = now;
          log(`[spam-public-channel] verification slice failed: ${error instanceof Error ? error.message : String(error)}`);
        }
      }
      if (stats && stats.processed > 0 && now - lastProgressLogAt >= 60_000) {
        lastProgressLogAt = now;
        log(`[spam-public-channel] processed=${stats.processed} matches=${stats.matches} ` +
          `negatives=${stats.negatives} deferred=${stats.deferred} pending=${stats.pendingRemaining} ` +
          `elapsed=${stats.elapsedMs}ms`);
      }
      if (stats && stats.deferred > 0 && now - lastErrorLogAt >= 60_000) {
        lastErrorLogAt = now;
        log(`[spam-public-channel] verification deferred (slice budget ${config.workerCpuSliceMs}ms); ` +
          `pending=${stats.pendingRemaining}`);
      }
      if (stopping) break;
      await sleep(config.workerIntervalMs);
    }
  } catch (error) {
    log(`[spam-public-channel] worker error: ${error instanceof Error ? error.message : String(error)}`);
    throw error;
  } finally {
    store.close();
    log('[spam-public-channel] worker stopped');
  }
}

async function main(): Promise<void> {
  const controller = new AbortController();
  process.once('SIGTERM', () => controller.abort());
  process.once('SIGINT', () => controller.abort());
  await runPublicChannelWorker({ signal: controller.signal });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error) => {
    console.error('[spam-public-channel] fatal startup error', error);
    process.exit(1);
  });
}
