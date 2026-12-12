import { readdir, stat, unlink } from 'node:fs/promises';
import { join } from 'node:path';

const PLAN_RETENTION_MS = 7 * 86_400_000;
const PENDING_RETENTION_MS = 60 * 60_000;
const STORED_FILE = /^[0-9a-f]{32}\.(json|pending)$/;

function ignoreMissing(error: unknown) {
  if ((error as NodeJS.ErrnoException)?.code !== 'ENOENT') throw error;
}

/** Expire plans stored before sharing was retired. */
export async function pruneExpiredHopReachPlans(directory: string, now = Date.now()) {
  const entries = await readdir(directory, { withFileTypes: true }).catch(error => {
    ignoreMissing(error);
    return [];
  });
  for (const entry of entries) {
    if (!entry.isFile() || !STORED_FILE.test(entry.name)) continue;
    const path = join(directory, entry.name);
    const info = await stat(path).catch(ignoreMissing);
    const retention = entry.name.endsWith('.pending') ? PENDING_RETENTION_MS : PLAN_RETENTION_MS;
    if (info && info.mtimeMs <= now - retention) await unlink(path).catch(ignoreMissing);
  }
}
