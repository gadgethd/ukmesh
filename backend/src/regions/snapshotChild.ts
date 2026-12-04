import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { REGION_SNAPSHOT_DEFERRED_EXIT_CODE, REGION_SNAPSHOT_TRY_ADMISSION_ARG,
  REGION_SNAPSHOT_STAGES, type RegionSnapshotChildOutcome } from './snapshotOutcome.js';

/** Deadline/abort applies to SQL, decode and publication, including a stuck child. */
export function runRegionSnapshotChild(signal: AbortSignal, options: {
  timeoutMs: number;
  totalTimeoutMs?: number;
  script?: URL;
  env?: NodeJS.ProcessEnv;
  killGraceMs?: number;
}): Promise<RegionSnapshotChildOutcome> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--max-old-space-size=640',
      fileURLToPath(options.script ?? new URL('../tools/rebuildRegionParticipation.js', import.meta.url)),
      REGION_SNAPSHOT_TRY_ADMISSION_ARG], {
      env: { ...process.env, ...options.env, REGION_SCOPE_ALLOW_EMPTY: '1' },
      stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    });
    let output = '', timedOut = false, ended = false;
    let stage: string = 'startup';
    let completedUnits = 0;
    let paused = false, lastPausedUnit = 0;
    child.on('message', message => {
      const known = REGION_SNAPSHOT_STAGES.find(value => value === message);
      if (known) stage = known;
      if (stage === 'scoped-packets' && message && typeof message === 'object'
        && 'regionUnit' in message && message.regionUnit === completedUnits + 1 && !paused && !timedOut) {
        completedUnits++;
        deadline.refresh();
      }
      if (stage === 'scoped-packets' && !timedOut && completedUnits > 0
        && message && typeof message === 'object' && 'regionHandoff' in message
        && message.regionHandoff === completedUnits && 'paused' in message) {
        if (!paused && lastPausedUnit < completedUnits && message.paused === true) {
          lastPausedUnit = completedUnits;
          paused = true;
          clearTimeout(deadline);
        } else if (paused && message.paused === false) {
          paused = false;
          deadline = setTimeout(expire, options.timeoutMs);
        }
      }
    });
    let hardKill: NodeJS.Timeout | undefined;
    const capture = (data: Buffer) => { output = (output + data.toString('utf8')).slice(-8_192); };
    child.stdout!.on('data', capture); child.stderr!.on('data', capture);
    const stop = () => {
      if (ended) return;
      child.kill('SIGTERM');
      if (!hardKill) hardKill = setTimeout(() => { if (!ended) child.kill('SIGKILL'); }, options.killGraceMs ?? 2_000);
    };
    const expire = () => { timedOut = true; stop(); };
    let deadline = setTimeout(expire, options.timeoutMs);
    const totalDeadline = setTimeout(expire, options.totalTimeoutMs ?? 4 * options.timeoutMs);
    const cleanup = () => {
      ended = true; clearTimeout(deadline); clearTimeout(totalDeadline); if (hardKill) clearTimeout(hardKill);
      signal.removeEventListener('abort', stop);
    };
    signal.addEventListener('abort', stop, { once: true });
    if (signal.aborted) stop();
    child.once('error', error => { cleanup(); reject(error); });
    child.once('close', (code, exitSignal) => {
      cleanup();
      if (signal.aborted) { reject(signal.reason ?? new Error('region snapshot aborted')); return; }
      if (timedOut) { reject(new Error(`REGION_SNAPSHOT_DEADLINE stage=${stage}`)); return; }
      if (code === REGION_SNAPSHOT_DEFERRED_EXIT_CODE) { resolve('deferred'); return; }
      if (code !== 0) { reject(new Error(`REGION_SNAPSHOT_CHILD_FAILED (${code ?? exitSignal}): ${output}`)); return; }
      resolve('completed');
    });
  });
}
