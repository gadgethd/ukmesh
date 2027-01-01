// ---------------------------------------------------------------------------
// Spam Watch public-channel identification configuration
//
// This index is deliberately independent from the website's channel registry:
// it lives in its own SQLite file and uses its own budgets. The environment
// names are Spam Watch specific so changing them cannot alter ingest/decrypt
// behaviour on the public website.
// ---------------------------------------------------------------------------

function envNum(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw == null || raw.trim() === '') return fallback;
  const parsed = Number(raw);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function envBool(env: NodeJS.ProcessEnv, name: string, fallback: boolean): boolean {
  const raw = env[name];
  if (raw == null || raw.trim() === '') return fallback;
  return !['0', 'false', 'no', 'off'].includes(raw.trim().toLowerCase());
}

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, Math.trunc(value)));
}

function listPaths(env: NodeJS.ProcessEnv, name: string): string[] {
  return (env[name] ?? '')
    .split(',')
    .map((entry) => entry.trim())
    .filter(Boolean);
}

export interface PublicChannelConfig {
  /** Master switch for the SQLite-backed check in the API/analyzer path. */
  enabled: boolean;

  /** Path to the separate public-channel SQLite database. */
  dbPath: string;

  /** Import the committed documented public channel list as a published source. */
  includePublishedRegistry: boolean;

  /** Published list files (CSV/TSV/JSONL/hashtag lines). */
  publishedLists: string[];

  /** Operator-provided list files (same formats). */
  operatorLists: string[];

  /** Legacy SPAM_PUBLIC_HASHTAGS setting, kept as an operator source. */
  legacyHashtags: string;

  /** Maximum number of candidate keys the request/analyzer path may try inline. */
  syncCandidateLimit: number;

  /** Hard fail-closed cap on candidates considered for one packet. */
  maxCandidatesPerLookup: number;

  /** Maximum accepted raw packet hex length. */
  maxRawHexChars: number;

  /** How long a negative result (miss/excluded/ambiguous) stays valid. */
  negativeTtlMs: number;

  /** Bounded persistent cache sizes. */
  verifiedCacheMaxRows: number;
  negativeCacheMaxRows: number;

  /** Bounded background verification queue. */
  pendingMaxRows: number;
  pendingMaxAgeMs: number;

  /** SQLite page cache and lock limits (strict memory/I/O budgets). */
  sqliteCacheKb: number;
  busyTimeoutMs: number;

  /** Background worker scheduling and resource budgets. */
  workerIntervalMs: number;
  workerCpuSliceMs: number;
  workerMaxRowsPerSlice: number;
  listRefreshMs: number;
  workerNice: number;

  /** Maximum parse errors retained by an import report. */
  maxListErrors: number;
}

const DEFAULT_DB_PATH = '/var/lib/meshcore-spam-public-channels/public-channels.sqlite';

export function loadPublicChannelConfig(env: NodeJS.ProcessEnv = process.env): PublicChannelConfig {
  const dbPath = (env['SPAM_PUBLIC_CHANNEL_DB'] ?? '').trim() || DEFAULT_DB_PATH;
  return {
    enabled: envBool(env, 'SPAM_PUBLIC_CHANNEL_ENABLED', true),
    dbPath,
    includePublishedRegistry: envBool(env, 'SPAM_PUBLIC_CHANNEL_INCLUDE_REGISTRY', true),
    publishedLists: listPaths(env, 'SPAM_PUBLIC_CHANNEL_PUBLISHED_LISTS'),
    operatorLists: listPaths(env, 'SPAM_PUBLIC_CHANNEL_OPERATOR_LISTS'),
    legacyHashtags: env['SPAM_PUBLIC_HASHTAGS'] ?? '',
    syncCandidateLimit: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_SYNC_CANDIDATES', 64), 0, 4096),
    maxCandidatesPerLookup: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_MAX_CANDIDATES', 20_000), 1, 1_000_000),
    maxRawHexChars: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_MAX_RAW_HEX', 600), 8, 4_000),
    negativeTtlMs: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_NEGATIVE_TTL_MS', 7 * 24 * 60 * 60 * 1000), 1_000, 90 * 24 * 60 * 60 * 1000),
    verifiedCacheMaxRows: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_VERIFIED_CACHE_MAX', 200_000), 1, 10_000_000),
    negativeCacheMaxRows: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_NEGATIVE_CACHE_MAX', 200_000), 1, 10_000_000),
    pendingMaxRows: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_PENDING_MAX', 10_000), 1, 1_000_000),
    pendingMaxAgeMs: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_PENDING_MAX_AGE_MS', 7 * 24 * 60 * 60 * 1000), 60_000, 90 * 24 * 60 * 60 * 1000),
    sqliteCacheKb: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_SQLITE_CACHE_KB', 4_096), 128, 262_144),
    busyTimeoutMs: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_BUSY_TIMEOUT_MS', 2_000), 50, 60_000),
    workerIntervalMs: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_WORKER_INTERVAL_MS', 1_000), 100, 60_000),
    workerCpuSliceMs: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_WORKER_CPU_SLICE_MS', 200), 5, 2_000),
    workerMaxRowsPerSlice: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_WORKER_MAX_ROWS', 20), 1, 10_000),
    listRefreshMs: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_LIST_REFRESH_MS', 15 * 60 * 1000), 1_000, 24 * 60 * 60 * 1000),
    workerNice: clamp(envNum(env, 'SPAM_PUBLIC_CHANNEL_WORKER_NICE', 10), 0, 19),
    maxListErrors: 20,
  };
}

export const DEFAULT_PUBLIC_CHANNEL_CONFIG: PublicChannelConfig = loadPublicChannelConfig({});
