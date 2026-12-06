/**
 * Worker thread entry point for path-beta resolution.
 * Each worker maintains its own DB connection pool and context cache,
 * keeping the main event loop free during CPU-heavy path computation.
 */
import { parentPort } from 'worker_threads';
import { hasCachedPathContext, loadPathContext, PathContextNeedsPreparation } from './context.js';
import { createWorkerContextPreparation } from './workerContext.js';
import { resolveBetaPathForPacketHash, resolveMultiObserverBetaPath, resolveLazyPathForPacketHash } from './resolver.js';
import { getHeldPath, setHeldPath, type HeldPathEntry } from './resolveCache.js';

if (!parentPort) throw new Error('resolveWorker must run as a worker thread');

type WorkerMessage = {
  id: number;
  type: 'resolve' | 'resolveMulti' | 'resolveLazy' | 'prepareContext';
  background: boolean;
  packetHash: string;
  network: string;
  observer?: string;
  stickyMap?: Record<string, string>;
  stickyAgeFraction?: number;
  heldPath?: HeldPathEntry;
};

const preparation = createWorkerContextPreparation(hasCachedPathContext,
  network => loadPathContext(network, {signal: AbortSignal.timeout(30_000)}),
  () => console.error('[path-context] background preparation failed'));

parentPort.on('message', async (msg: WorkerMessage) => {
  if (msg.background && preparation.prepare(msg.network)) {
    parentPort!.postMessage({id: msg.id, ok: true, preparingContext: true});
    return;
  }
  if (msg.type === 'prepareContext') {
    parentPort!.postMessage({id: msg.id, ok: true});
    return;
  }
  await preparation.inProgress(msg.network);
  const stickyMap = msg.stickyMap ? new Map(Object.entries(msg.stickyMap)) : undefined;
  const heldPath = msg.heldPath ?? getHeldPath(msg.packetHash, msg.network);
  // Observation reads and the authority check can outlive the cache entry
  // observed at admission. Only preparation may rebuild a graph for optional work.
  // Background counts are already tracked by the pool. Keep detailed path
  // diagnostics for interactive resolution and avoid logging each warmup.
  const options = { heldPath, cachedContextOnly: msg.background, log: !msg.background };
  const run = msg.type === 'resolveLazy'
    ? resolveLazyPathForPacketHash(msg.packetHash, msg.network, options)
    : msg.type === 'resolveMulti'
      ? resolveMultiObserverBetaPath(msg.packetHash, msg.network, stickyMap, msg.stickyAgeFraction, options)
      : resolveBetaPathForPacketHash(
          msg.packetHash,
          msg.network,
          msg.observer,
          stickyMap,
          msg.stickyAgeFraction,
          options,
        );

  run
    .then((result) => {
      if (result && msg.type !== 'resolveLazy' && 'canonicalPath' in result) {
        const path = result.canonicalPath
          .map((hop: { nodeId?: string | null }) => hop.nodeId ?? '')
          .filter(Boolean);
        if (path.length === result.canonicalPath.length && path.length > 0) {
          setHeldPath(msg.packetHash, msg.network, {
            path,
            resolvedAt: Date.now(),
            physical: true,
          });
        }
      }
      parentPort!.postMessage({ id: msg.id, ok: true, result: result ?? null });
    })
    .catch((err: Error) => {
      if (msg.background && err instanceof PathContextNeedsPreparation) {
        preparation.prepare(msg.network, true);
        parentPort!.postMessage({id: msg.id, ok: true, preparingContext: true});
        return;
      }
      parentPort!.postMessage({id: msg.id, ok: false, error: err.message});
    });
});
