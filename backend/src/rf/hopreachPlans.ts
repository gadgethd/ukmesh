import { randomBytes } from 'node:crypto';
import { mkdir, readFile, readdir, rename, stat, unlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { HOPREACH_REPEATER_KEY, type HopReachRepeater } from './hopreachWorkspace.js';

export const HOPREACH_SHARE_ID = /^[0-9a-f]{32}$/;
const RETENTION_MS = 7 * 86_400_000;
const MAX_ACTIVE = 5_000;
const MAX_STORAGE_BYTES = 128 * 1024 * 1024;
const MAX_SITES = 250;
const STORED_FILE = /^[0-9a-f]{32}\.(json|pending)$/;

type Site = { lat: number; lon: number; antennaHeightM: number | null };
type RepeaterOverride = Site & { pubkey: string };
type SharedPlan = { repeaters: Site[]; overrides: RepeaterOverride[] };
type StoredPlan = { expires: number; plan: SharedPlan };

export class HopReachPlanCapacityError extends Error {}

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown> : null;
}

function coordinates(value: unknown): Site | null {
  const item = record(value);
  if (!item) return null;
  const { lat, lon, antennaHeightM } = item;
  if (typeof lat !== 'number' || !Number.isFinite(lat) || Math.abs(lat) > 90
    || typeof lon !== 'number' || !Number.isFinite(lon) || Math.abs(lon) > 180) return null;
  if (antennaHeightM != null && (typeof antennaHeightM !== 'number'
    || !Number.isFinite(antennaHeightM) || antennaHeightM < 0 || antennaHeightM > 500)) return null;
  return { lat, lon, antennaHeightM: antennaHeightM ?? null };
}

export function parseSharedHopReachPlan(input: unknown): SharedPlan | null {
  const value = record(input);
  if (!value || !Array.isArray(value['repeaters']) || !Array.isArray(value['overrides'])
    || value['repeaters'].length + value['overrides'].length > MAX_SITES) return null;
  const repeaters: Site[] = [];
  const overrides: RepeaterOverride[] = [];
  for (const raw of value['repeaters']) {
    const point = coordinates(raw);
    if (!point) return null;
    repeaters.push(point);
  }
  for (const raw of value['overrides']) {
    const point = coordinates(raw);
    const key = record(raw)?.['pubkey'];
    if (!point || typeof key !== 'string' || !HOPREACH_REPEATER_KEY.test(key)) return null;
    overrides.push({ ...point, pubkey: key.toLowerCase() });
  }
  return repeaters.length + overrides.length > 0 ? { repeaters, overrides } : null;
}

export function renderSharedHopReachPlan(plan: SharedPlan, directory: ReadonlyMap<string, HopReachRepeater>) {
  return {
    name: 'Shared plan',
    repeaters: plan.repeaters.map((site, index) => ({ ...site, id: `shared-${index + 1}`, label: `Planned #${index + 1}` })),
    overrides: plan.overrides.flatMap(site => {
      const current = directory.get(site.pubkey);
      return current ? [{ ...site, origLat: current.lat, origLon: current.lon, label: current.name ?? 'Repeater' }] : [];
    }),
    hopChains: [],
    notes: '',
  };
}

function isNotFound(error: unknown) {
  return (error as NodeJS.ErrnoException)?.code === 'ENOENT';
}

/** The website API owns one writer. Atomic renames keep concurrent GETs on whole files. */
export function createHopReachPlanStore(directory: string, now = Date.now) {
  let writing = false;

  async function inspect() {
    await mkdir(directory, { recursive: true, mode: 0o700 });
    let bytes = 0;
    let entries = 0;
    const expiry = now() - RETENTION_MS;
    for (const name of await readdir(directory)) {
      if (!STORED_FILE.test(name)) continue;
      const path = join(directory, name);
      const info = await stat(path).catch(error => { if (isNotFound(error)) return null; throw error; });
      if (!info?.isFile()) continue;
      const pending = name.endsWith('.pending');
      if (info.mtimeMs <= (pending ? now() - 60 * 60_000 : expiry)) {
        await unlink(path).catch(error => { if (!isNotFound(error)) throw error; });
        continue;
      }
      entries += 1;
      bytes += info.size;
    }
    return { bytes, entries };
  }

  async function save(plan: SharedPlan) {
    if (writing) throw new HopReachPlanCapacityError();
    writing = true;
    try {
      const inventory = await inspect();
      const id = randomBytes(16).toString('hex');
      const expires = now() + RETENTION_MS;
      const body = JSON.stringify({ expires, plan } satisfies StoredPlan);
      if (inventory.entries >= MAX_ACTIVE || inventory.bytes + Buffer.byteLength(body) > MAX_STORAGE_BYTES) {
        throw new HopReachPlanCapacityError();
      }
      const temporary = join(directory, id + '.pending');
      try {
        await writeFile(temporary, body, { flag: 'wx', mode: 0o600 });
        await rename(temporary, join(directory, id + '.json'));
      } finally {
        await unlink(temporary).catch(error => { if (!isNotFound(error)) throw error; });
      }
      return { id, expires: new Date(expires).toISOString() };
    } finally {
      writing = false;
    }
  }

  async function read(id: string) {
    if (!HOPREACH_SHARE_ID.test(id)) return null;
    try {
      const body = JSON.parse(await readFile(join(directory, id + '.json'), 'utf8')) as StoredPlan;
      return body.expires > now() ? parseSharedHopReachPlan(body.plan) : null;
    } catch (error) {
      if (isNotFound(error)) return null;
      throw error;
    }
  }

  return { save, read, prune: inspect };
}
