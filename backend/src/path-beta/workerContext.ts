/** A worker prepares one complete graph at a time. Speculative packets can
 * defer while it loads. Interactive requests keep their normal caller deadline. */
export function createWorkerContextPreparation(
  cached: (network: string) => boolean,
  load: (network: string) => Promise<unknown>,
  failed: (error: unknown) => void,
) {
  let active: {network: string; promise: Promise<void>} | undefined;
  let retryAfter: {network: string; time: number} | undefined;
  return {
    prepare(network: string, verifiedMiss = false) {
      if (active?.network === network) return true;
      if (!verifiedMiss && cached(network)) return false;
      if (retryAfter?.network === network && Date.now() < retryAfter.time) return true;
      if (!active) {
        const promise = load(network).then(() => {
          if (!cached(network)) throw new Error('PATH_CONTEXT_EXCEEDS_CACHE_BUDGET');
        }).catch(error => {
          retryAfter = {network, time: Date.now() + 30_000};
          failed(error);
        }).finally(() => { active = undefined; });
        active = {network, promise};
      }
      return true;
    },
    inProgress(network: string) {
      return active?.network === network ? active.promise : undefined;
    },
  };
}
