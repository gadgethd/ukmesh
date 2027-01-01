import { DatabaseSync } from 'node:sqlite';
import { chmodSync, existsSync, mkdirSync, statSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { dirname } from 'node:path';
import type { PublicChannelConfig } from './publicChannelConfig.js';
import {
  ChannelListParseError,
  normalizeChannelEntries,
  parseChannelListLines,
  publishedRegistryEntries,
  parseLegacyHashtags,
  readChannelListLines,
  type ChannelListKind,
  type NormalizedChannelEntry,
  type RawListEntry,
} from './publicChannelLists.js';

// ---------------------------------------------------------------------------
// Separate disk-backed public-channel index for Spam Watch.
//
// This SQLite file is intentionally independent from the website's channel
// registry (channelRegistry.ts / Postgres). It only stores documented public
// channel entries, collision-safe verification caches and a bounded background
// verification queue. Nothing here writes to the website registry.
// ---------------------------------------------------------------------------

export const PUBLISHED_REGISTRY_SOURCE = 'published:registry';
export const OPERATOR_ENV_SOURCE = 'operator:env';

export interface ChannelCandidate {
  fingerprint: Buffer;
  secret: Buffer;
  name: string;
}

export interface VerifiedMatchRecord {
  name: string;
  digest: string;
  sample: string;
}

export type NegativeOutcome = 'none' | 'ambiguous' | 'excluded';

export interface PendingLookup {
  packetKey: Buffer;
  channelHash: number;
  rawHex: string;
  attempts: number;
}

export interface ImportSourceResult {
  source: string;
  kind: ChannelListKind;
  entries: number;
  revision: string;
  changed: boolean;
  registryVersion: number;
  removedMemberships: number;
  removedChannels: number;
  errors: ChannelListParseError[];
}

export interface ListFileSyncResult extends ImportSourceResult {
  file: string;
  skipped: boolean;
}

export interface PruneResult {
  expiredNegative: number;
  staleNegative: number;
  staleVerified: number;
  excessVerified: number;
  excessNegative: number;
  expiredPending: number;
  excessPending: number;
}

export interface PublicChannelStats {
  dbPath: string;
  dbBytes: number;
  registryVersion: number;
  sources: number;
  channels: number;
  verifiedMatches: number;
  negativeCache: number;
  pendingLookups: number;
  byHash: Record<string, number>;
  updatedAt: number;
}

const CHANNEL_SCHEMA = `
CREATE TABLE IF NOT EXISTS settings (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channel_sources (
  source      TEXT PRIMARY KEY,
  kind        TEXT NOT NULL CHECK (kind IN ('published','operator')),
  revision    TEXT NOT NULL,
  entry_count INTEGER NOT NULL,
  imported_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS public_channels (
  fingerprint  BLOB PRIMARY KEY,
  secret       BLOB NOT NULL,
  channel_hash INTEGER NOT NULL,
  name         TEXT NOT NULL,
  name_kind    TEXT NOT NULL CHECK (name_kind IN ('published','operator')),
  created_at   INTEGER NOT NULL,
  updated_at   INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS public_channels_hash_idx
  ON public_channels (channel_hash, fingerprint, name, secret);

CREATE TABLE IF NOT EXISTS channel_memberships (
  source      TEXT NOT NULL REFERENCES channel_sources(source) ON DELETE CASCADE,
  fingerprint BLOB NOT NULL REFERENCES public_channels(fingerprint) ON DELETE CASCADE,
  PRIMARY KEY (source, fingerprint)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS channel_memberships_fingerprint_idx
  ON channel_memberships (fingerprint);

CREATE TABLE IF NOT EXISTS verified_matches (
  packet_key          BLOB PRIMARY KEY,
  channel_fingerprint BLOB NOT NULL REFERENCES public_channels(fingerprint) ON DELETE CASCADE,
  digest              TEXT NOT NULL,
  sample              TEXT NOT NULL,
  registry_version    INTEGER NOT NULL,
  created_at          INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS verified_matches_channel_idx
  ON verified_matches (channel_fingerprint);

CREATE INDEX IF NOT EXISTS verified_matches_created_idx
  ON verified_matches (created_at);

CREATE TABLE IF NOT EXISTS negative_cache (
  packet_key       BLOB PRIMARY KEY,
  outcome          TEXT NOT NULL CHECK (outcome IN ('none','ambiguous','excluded')),
  registry_version INTEGER NOT NULL,
  created_at       INTEGER NOT NULL,
  expires_at       INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS negative_cache_expires_idx
  ON negative_cache (expires_at);

CREATE TABLE IF NOT EXISTS pending_lookups (
  packet_key   BLOB PRIMARY KEY,
  channel_hash INTEGER NOT NULL,
  raw_hex      TEXT NOT NULL,
  created_at   INTEGER NOT NULL,
  attempts     INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS pending_lookups_created_idx
  ON pending_lookups (created_at);
`;

type SqliteStatement = ReturnType<DatabaseSync['prepare']>;

export class PublicChannelStore {
  readonly config: PublicChannelConfig;
  readonly dbPath: string;
  private db: DatabaseSync;
  private readonly statements = new Map<string, SqliteStatement>();
  private closed = false;

  constructor(config: PublicChannelConfig) {
    this.config = config;
    this.dbPath = config.dbPath;
    if (this.dbPath !== ':memory:') {
      const dir = dirname(this.dbPath);
      if (!existsSync(dir)) mkdirSync(dir, { recursive: true, mode: 0o750 });
      try { chmodSync(dir, 0o750); } catch { /* best effort */ }
    }
    this.db = new DatabaseSync(this.dbPath);
    try {
      if (this.dbPath !== ':memory:') {
        try { chmodSync(this.dbPath, 0o600); } catch { /* best effort */ }
        this.db.exec('PRAGMA journal_mode=WAL');
      }
      this.db.exec(`PRAGMA synchronous=NORMAL;
        PRAGMA foreign_keys=ON;
        PRAGMA busy_timeout=${Math.trunc(config.busyTimeoutMs)};
        PRAGMA cache_size=-${Math.trunc(config.sqliteCacheKb)};
        PRAGMA mmap_size=0;
        PRAGMA temp_store=FILE;
        PRAGMA wal_autocheckpoint=1000;`);
      this.db.exec(CHANNEL_SCHEMA);
      const verifiedColumns = this.db.prepare("PRAGMA table_info('verified_matches')").all() as Array<{ name: string }>;
      if (!verifiedColumns.some((column) => column.name === 'registry_version')) {
        this.db.exec('ALTER TABLE verified_matches ADD COLUMN registry_version INTEGER NOT NULL DEFAULT 1');
      }
      this.db.exec("INSERT OR IGNORE INTO settings(key, value) VALUES ('registry_version', '1')");
    } catch (error) {
      try { this.db.close(); } catch { /* ignore */ }
      throw error;
    }
  }

  static open(config: PublicChannelConfig): PublicChannelStore {
    return new PublicChannelStore(config);
  }

  private prep(sql: string): SqliteStatement {
    const cached = this.statements.get(sql);
    if (cached) return cached;
    const statement = this.db.prepare(sql);
    this.statements.set(sql, statement);
    return statement;
  }

  private transaction<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (error) {
      try { this.db.exec('ROLLBACK'); } catch { /* ignore */ }
      throw error;
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    try { this.db.close(); } catch { /* ignore */ }
  }

  registryVersion(): number {
    const row = this.prep("SELECT value FROM settings WHERE key = 'registry_version'").get() as { value?: string } | undefined;
    const value = Number(row?.value ?? 1);
    return Number.isSafeInteger(value) && value > 0 ? value : 1;
  }

  getSetting(key: string): string | undefined {
    const row = this.prep('SELECT value FROM settings WHERE key = ?').get(key) as { value?: string } | undefined;
    return row?.value;
  }

  setSetting(key: string, value: string): void {
    this.prep(`INSERT INTO settings(key, value) VALUES (?, ?)
      ON CONFLICT(key) DO UPDATE SET value = excluded.value`).run(key, value);
  }

  sourceExists(source: string): boolean {
    return this.prep('SELECT 1 AS found FROM channel_sources WHERE source = ?').get(source) !== undefined;
  }

  private countValidEntryErrors(errors: ChannelListParseError[], maxErrors: number): ChannelListParseError[] {
    return errors.slice(0, maxErrors);
  }

  /**
   * Import a list into a named source. Existing channels shared with another
   * source remain active; entries removed from this source are pruned only
   * when no other source still provides them. Streams raw rows into a temp
   * staging table so millions of entries stay bounded in memory.
   */
  importSource(
    source: string,
    kind: ChannelListKind,
    rawEntries: Iterable<RawListEntry>,
    options: { now?: number; errors?: ChannelListParseError[] } = {},
  ): ImportSourceResult {
    const now = options.now ?? Date.now();
    const errors = options.errors ?? [];
    const maxErrors = this.config.maxListErrors;

    // Staging lives in the main SQLite file (not /tmp): container tmpfs is
    // small, and multi-million-row lists would overflow a 64 MiB temp mount.
    this.db.exec(`CREATE TABLE IF NOT EXISTS import_staged (
      fingerprint BLOB PRIMARY KEY,
      secret BLOB NOT NULL,
      channel_hash INTEGER NOT NULL,
      name TEXT NOT NULL,
      name_kind TEXT NOT NULL
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS import_removed (
      fingerprint BLOB PRIMARY KEY
    ) WITHOUT ROWID;
    DELETE FROM import_staged;
    DELETE FROM import_removed;`);

    const insertStaged = this.prep(`INSERT INTO import_staged(fingerprint, secret, channel_hash, name, name_kind)
      VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(fingerprint) DO UPDATE SET
        secret = excluded.secret,
        channel_hash = excluded.channel_hash,
        name = excluded.name,
        name_kind = excluded.name_kind`);

    const revisionHash = createHash('sha256');
    let normalizedCount = 0;

    // Stage outside the main write transaction: readers/writers of the live
    // index are not blocked while a large list is parsed and inserted.
    this.db.exec('BEGIN');
    try {
      let batch = 0;
      for (const entry of normalizeChannelEntries(rawEntries, kind, errors, maxErrors)) {
        const normalized: NormalizedChannelEntry = entry;
        revisionHash.update(`${normalized.name}\u0000${normalized.secretHex}\n`, 'utf8');
        insertStaged.run(
          normalized.fingerprint,
          normalized.secret,
          normalized.channelHash,
          normalized.name,
          kind,
        );
        normalizedCount += 1;
        batch += 1;
        if (batch >= 10_000) {
          this.db.exec('COMMIT');
          this.db.exec('BEGIN');
          batch = 0;
        }
      }
      this.db.exec('COMMIT');
    } catch (error) {
      try { this.db.exec('ROLLBACK'); } catch { /* ignore */ }
      throw error;
    }

    if (normalizedCount === 0 && errors.length > 0) {
      throw new Error(`no valid entries in list (${errors[0]?.message ?? 'parse error'})`);
    }

    const stagedCount = Number((this.db.prepare('SELECT COUNT(*) AS n FROM import_staged').get() as { n: number }).n);
    const revision = revisionHash.digest('hex');
    const existing = this.prep('SELECT revision, entry_count FROM channel_sources WHERE source = ?')
      .get(source) as { revision?: string; entry_count?: number } | undefined;

    if (existing?.revision === revision && Number(existing.entry_count) === stagedCount) {
      this.db.exec('DELETE FROM import_staged');
      return {
        source, kind, entries: stagedCount, revision, changed: false,
        registryVersion: this.registryVersion(), removedMemberships: 0, removedChannels: 0,
        errors: this.countValidEntryErrors(errors, maxErrors),
      };
    }

    let removedMemberships = 0;
    let removedChannels = 0;
    const version = this.transaction(() => {
      this.prep(`INSERT INTO channel_sources(source, kind, revision, entry_count, imported_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(source) DO UPDATE SET
          kind = excluded.kind,
          revision = excluded.revision,
          entry_count = excluded.entry_count,
          imported_at = excluded.imported_at`).run(source, kind, revision, stagedCount, now);

      this.prep(`INSERT OR IGNORE INTO import_removed(fingerprint)
        SELECT m.fingerprint FROM channel_memberships m
         WHERE m.source = ?
           AND NOT EXISTS (SELECT 1 FROM import_staged s WHERE s.fingerprint = m.fingerprint)`).run(source);
      const removedRows = this.db.prepare('SELECT COUNT(*) AS n FROM import_removed').get() as { n: number };
      removedMemberships = Number(removedRows.n);
      this.prep(`DELETE FROM channel_memberships
        WHERE source = ? AND fingerprint IN (SELECT fingerprint FROM import_removed)`).run(source);

      this.prep(`INSERT INTO public_channels(fingerprint, secret, channel_hash, name, name_kind, created_at, updated_at)
        SELECT fingerprint, secret, channel_hash, name, name_kind, ?, ?
          FROM import_staged
         WHERE 1
        ON CONFLICT(fingerprint) DO UPDATE SET
          secret = excluded.secret,
          channel_hash = excluded.channel_hash,
          name = CASE
            WHEN excluded.name_kind = 'operator' OR public_channels.name_kind <> 'operator' THEN excluded.name
            ELSE public_channels.name
          END,
          name_kind = CASE
            WHEN excluded.name_kind = 'operator' THEN 'operator'
            ELSE public_channels.name_kind
          END,
          updated_at = excluded.updated_at`).run(now, now);

      this.prep(`INSERT OR IGNORE INTO channel_memberships(source, fingerprint)
        SELECT ?, fingerprint FROM import_staged`).run(source);

      const deleted = this.prep(`DELETE FROM public_channels
        WHERE fingerprint IN (SELECT fingerprint FROM import_removed)
          AND NOT EXISTS (SELECT 1 FROM channel_memberships m WHERE m.fingerprint = public_channels.fingerprint)`).run();
      removedChannels = Number(deleted.changes ?? 0);

      this.prep("UPDATE settings SET value = CAST(value AS INTEGER) + 1 WHERE key = 'registry_version'").run();
      this.db.exec('DELETE FROM import_staged');
      this.db.exec('DELETE FROM import_removed');
      return this.registryVersion();
    });

    return {
      source, kind, entries: stagedCount, revision, changed: true, registryVersion: version,
      removedMemberships, removedChannels, errors: this.countValidEntryErrors(errors, maxErrors),
    };
  }

  /** Refresh the committed documented public list and legacy operator hashtags. */
  refreshBuiltinSources(now = Date.now()): ImportSourceResult[] {
    const results: ImportSourceResult[] = [];
    if (this.config.includePublishedRegistry) {
      results.push(this.importSource(
        PUBLISHED_REGISTRY_SOURCE, 'published', publishedRegistryEntries(), { now },
      ));
    }
    const hashtags = parseLegacyHashtags(this.config.legacyHashtags);
    if (hashtags.length > 0) {
      results.push(this.importSource(OPERATOR_ENV_SOURCE, 'operator', hashtags, { now }));
    } else if (this.sourceExists(OPERATOR_ENV_SOURCE)) {
      results.push(this.importSource(OPERATOR_ENV_SOURCE, 'operator', [], { now }));
    }
    return results;
  }

  /**
   * Synchronise one configured list file. Files are only re-imported when
   * their size/mtime signature changes (or force=true); content changes are
   * still committed atomically inside importSource.
   */
  syncListFile(
    kind: ChannelListKind,
    sourceLabel: string,
    filePath: string,
    options: { now?: number; force?: boolean } = {},
  ): ListFileSyncResult {
    const now = options.now ?? Date.now();
    const source = `${kind}:file:${sourceLabel}`;
    const stat = statSync(filePath);
    const signature = `${stat.size}:${Math.trunc(stat.mtimeMs)}`;
    const signatureKey = `list_signature:${source}`;
    if (!options.force && this.sourceExists(source) && this.getSetting(signatureKey) === signature) {
      return {
        source, kind, entries: 0, revision: '', changed: false, skipped: true,
        registryVersion: this.registryVersion(), removedMemberships: 0, removedChannels: 0, errors: [],
        file: filePath,
      };
    }
    const errors: ChannelListParseError[] = [];
    const result = this.importSource(
      source, kind, parseChannelListLines(readChannelListLines(filePath)),
      { now, errors },
    );
    this.setSetting(signatureKey, signature);
    return { ...result, file: filePath, skipped: false, errors };
  }

  syncConfiguredLists(options: { now?: number; force?: boolean } = {}): ListFileSyncResult[] {
    const now = options.now ?? Date.now();
    const results: ListFileSyncResult[] = [];
    for (const [kind, files] of [
      ['published', this.config.publishedLists],
      ['operator', this.config.operatorLists],
    ] as const) {
      const used = new Set<string>();
      for (const file of files) {
        results.push(this.syncListFile(kind, sourceLabelForPath(file, used), file, { ...options, now }));
      }
    }
    return results;
  }

  /** Remove a source and any channels no longer provided by another source. */
  removeSource(source: string): { removedMemberships: number; removedChannels: number; version: number } {
    return this.transaction(() => {
      const removed = this.prep('SELECT COUNT(*) AS n FROM channel_memberships WHERE source = ?').get(source) as { n: number };
      this.db.exec(`CREATE TABLE IF NOT EXISTS import_removed (fingerprint BLOB PRIMARY KEY) WITHOUT ROWID; DELETE FROM import_removed;`);
      this.prep('INSERT OR IGNORE INTO import_removed(fingerprint) SELECT fingerprint FROM channel_memberships WHERE source = ?').run(source);
      this.prep('DELETE FROM channel_memberships WHERE source = ?').run(source);
      const deleted = this.prep(`DELETE FROM public_channels
        WHERE fingerprint IN (SELECT fingerprint FROM import_removed)
          AND NOT EXISTS (SELECT 1 FROM channel_memberships m WHERE m.fingerprint = public_channels.fingerprint)`).run();
      this.prep('DELETE FROM channel_sources WHERE source = ?').run(source);
      this.prep("UPDATE settings SET value = CAST(value AS INTEGER) + 1 WHERE key = 'registry_version'").run();
      this.db.exec('DELETE FROM import_removed');
      return {
        removedMemberships: Number(removed.n),
        removedChannels: Number(deleted.changes ?? 0),
        version: this.registryVersion(),
      };
    });
  }

  countCandidates(channelHash: number): number {
    const row = this.prep('SELECT COUNT(*) AS n FROM public_channels WHERE channel_hash = ?')
      .get(channelHash) as { n: number };
    return Number(row.n);
  }

  candidatesForHash(channelHash: number, limit: number): ChannelCandidate[] {
    const rows = this.prep(`SELECT fingerprint, secret, name
        FROM public_channels
       WHERE channel_hash = ?
       ORDER BY fingerprint
       LIMIT ?`).all(channelHash, Math.max(0, Math.trunc(limit))) as Array<{
      fingerprint: Uint8Array;
      secret: Uint8Array;
      name: string;
    }>;
    return rows.map((row) => ({
      fingerprint: Buffer.from(row.fingerprint),
      secret: Buffer.from(row.secret),
      name: row.name,
    }));
  }

  getVerifiedMatch(packetKey: Buffer, registryVersion = this.registryVersion()): VerifiedMatchRecord | null {
    const row = this.prep(`SELECT c.name AS name, v.digest AS digest, v.sample AS sample
        FROM verified_matches v
        JOIN public_channels c ON c.fingerprint = v.channel_fingerprint
       WHERE v.packet_key = ? AND v.registry_version = ?`)
      .get(packetKey, registryVersion) as
      { name: string; digest: string; sample: string } | undefined;
    return row ? { name: row.name, digest: row.digest, sample: row.sample } : null;
  }

  putVerifiedMatch(
    packetKey: Buffer,
    channelFingerprint: Buffer,
    digest: string,
    sample: string,
    now = Date.now(),
    registryVersion = this.registryVersion(),
  ): void {
    this.transaction(() => {
      this.prep(`INSERT INTO verified_matches(packet_key, channel_fingerprint, digest, sample, registry_version, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(packet_key) DO UPDATE SET
          channel_fingerprint = excluded.channel_fingerprint,
          digest = excluded.digest,
          sample = excluded.sample,
          registry_version = excluded.registry_version,
          created_at = excluded.created_at`)
        .run(packetKey, channelFingerprint, digest, sample, registryVersion, now);
      this.prep('DELETE FROM negative_cache WHERE packet_key = ?').run(packetKey);
    });
  }

  getNegative(packetKey: Buffer, now: number, registryVersion: number): NegativeOutcome | null {
    const row = this.prep('SELECT outcome, registry_version, expires_at FROM negative_cache WHERE packet_key = ?')
      .get(packetKey) as { outcome?: string; registry_version?: number; expires_at?: number } | undefined;
    if (!row) return null;
    if (Number(row.registry_version) !== registryVersion) return null;
    if (Number(row.expires_at) <= now) return null;
    if (row.outcome === 'none' || row.outcome === 'ambiguous' || row.outcome === 'excluded') return row.outcome;
    return null;
  }

  putNegative(
    packetKey: Buffer,
    outcome: NegativeOutcome,
    now: number,
    ttlMs: number,
    registryVersion: number,
  ): void {
    this.transaction(() => {
      this.prep(`INSERT INTO negative_cache(packet_key, outcome, registry_version, created_at, expires_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(packet_key) DO UPDATE SET
          outcome = excluded.outcome,
          registry_version = excluded.registry_version,
          created_at = excluded.created_at,
          expires_at = excluded.expires_at`).run(packetKey, outcome, registryVersion, now, now + ttlMs);
      this.prep('DELETE FROM verified_matches WHERE packet_key = ?').run(packetKey);
    });
  }

  deleteVerdict(packetKey: Buffer): void {
    this.transaction(() => {
      this.prep('DELETE FROM verified_matches WHERE packet_key = ?').run(packetKey);
      this.prep('DELETE FROM negative_cache WHERE packet_key = ?').run(packetKey);
    });
  }

  enqueuePending(packetKey: Buffer, channelHash: number, rawHex: string, now = Date.now()): boolean {
    const inserted = this.prep(`INSERT OR IGNORE INTO pending_lookups(packet_key, channel_hash, raw_hex, created_at, attempts)
      SELECT ?, ?, ?, ?, 0
       WHERE (SELECT COUNT(*) FROM pending_lookups) < ?`)
      .run(packetKey, channelHash, rawHex, now, this.config.pendingMaxRows);
    return Number(inserted.changes ?? 0) > 0;
  }

  pendingCount(): number {
    const row = this.prep('SELECT COUNT(*) AS n FROM pending_lookups').get() as { n: number };
    return Number(row.n);
  }

  pendingBatch(limit: number): PendingLookup[] {
    const rows = this.prep(`SELECT packet_key, channel_hash, raw_hex, attempts
        FROM pending_lookups
       ORDER BY created_at ASC, packet_key ASC
       LIMIT ?`).all(Math.max(1, Math.trunc(limit))) as Array<{
      packet_key: Uint8Array;
      channel_hash: number;
      raw_hex: string;
      attempts: number;
    }>;
    return rows.map((row) => ({
      packetKey: Buffer.from(row.packet_key),
      channelHash: Number(row.channel_hash),
      rawHex: row.raw_hex,
      attempts: Number(row.attempts),
    }));
  }

  deletePending(packetKey: Buffer): void {
    this.prep('DELETE FROM pending_lookups WHERE packet_key = ?').run(packetKey);
  }

  incrementPendingAttempt(packetKey: Buffer): void {
    this.prep('UPDATE pending_lookups SET attempts = attempts + 1 WHERE packet_key = ?').run(packetKey);
  }

  /** Rotate a deferred row to the back of the queue without dropping it. */
  deferPending(packetKey: Buffer, now = Date.now()): void {
    this.prep('UPDATE pending_lookups SET attempts = attempts + 1, created_at = ? WHERE packet_key = ?')
      .run(now, packetKey);
  }

  prune(now = Date.now(), limit = 500): PruneResult {
    const boundedLimit = Math.max(1, Math.trunc(limit));
    return this.transaction(() => {
      const expiredNegative = Number(this.prep(
        'DELETE FROM negative_cache WHERE packet_key IN (SELECT packet_key FROM negative_cache WHERE expires_at <= ? LIMIT ?)',
      ).run(now, boundedLimit).changes ?? 0);
      const version = this.registryVersion();
      const staleNegative = Number(this.prep(
        'DELETE FROM negative_cache WHERE packet_key IN (SELECT packet_key FROM negative_cache WHERE registry_version <> ? LIMIT ?)',
      ).run(version, boundedLimit).changes ?? 0);
      const staleVerified = Number(this.prep(
        'DELETE FROM verified_matches WHERE packet_key IN (SELECT packet_key FROM verified_matches WHERE registry_version <> ? LIMIT ?)',
      ).run(version, boundedLimit).changes ?? 0);

      let excessVerified = 0;
      const verifiedCount = Number((this.db.prepare('SELECT COUNT(*) AS n FROM verified_matches').get() as { n: number }).n);
      if (verifiedCount > this.config.verifiedCacheMaxRows) {
        const excess = Math.min(boundedLimit, verifiedCount - this.config.verifiedCacheMaxRows);
        excessVerified = Number(this.prep(`DELETE FROM verified_matches
          WHERE packet_key IN (SELECT packet_key FROM verified_matches ORDER BY created_at ASC, packet_key ASC LIMIT ?)`)
          .run(excess).changes ?? 0);
      }
      let excessNegative = 0;
      const negativeCount = Number((this.db.prepare('SELECT COUNT(*) AS n FROM negative_cache').get() as { n: number }).n);
      if (negativeCount > this.config.negativeCacheMaxRows) {
        const excess = Math.min(boundedLimit, negativeCount - this.config.negativeCacheMaxRows);
        excessNegative = Number(this.prep(`DELETE FROM negative_cache
          WHERE packet_key IN (SELECT packet_key FROM negative_cache ORDER BY created_at ASC, packet_key ASC LIMIT ?)`)
          .run(excess).changes ?? 0);
      }
      const expiredPending = Number(this.prep(
        'DELETE FROM pending_lookups WHERE packet_key IN (SELECT packet_key FROM pending_lookups WHERE created_at < ? LIMIT ?)',
      ).run(now - this.config.pendingMaxAgeMs, boundedLimit).changes ?? 0);
      let excessPending = 0;
      const pendingCount = this.pendingCount();
      if (pendingCount > this.config.pendingMaxRows) {
        const excess = Math.min(boundedLimit, pendingCount - this.config.pendingMaxRows);
        excessPending = Number(this.prep(`DELETE FROM pending_lookups
          WHERE packet_key IN (SELECT packet_key FROM pending_lookups ORDER BY created_at ASC, packet_key ASC LIMIT ?)`)
          .run(excess).changes ?? 0);
      }
      return {
        expiredNegative, staleNegative, staleVerified, excessVerified, excessNegative, expiredPending, excessPending,
      };
    });
  }

  stats(now = Date.now()): PublicChannelStats {
    const scalar = (sql: string): number => Number((this.db.prepare(sql).get() as { n: number }).n);
    const byHash: Record<string, number> = {};
    const hashRows = this.db.prepare(`SELECT channel_hash, COUNT(*) AS n
        FROM public_channels GROUP BY channel_hash ORDER BY channel_hash`).all() as Array<{ channel_hash: number; n: number }>;
    for (const row of hashRows) byHash[Number(row.channel_hash).toString(16).padStart(2, '0')] = Number(row.n);
    let dbBytes = 0;
    if (this.dbPath !== ':memory:') {
      for (const suffix of ['', '-wal', '-shm']) {
        const file = `${this.dbPath}${suffix}`;
        if (!existsSync(file)) continue;
        try { dbBytes += statSync(file).size; } catch { /* ignore */ }
      }
    }
    return {
      dbPath: this.dbPath,
      dbBytes,
      registryVersion: this.registryVersion(),
      sources: scalar('SELECT COUNT(*) AS n FROM channel_sources'),
      channels: scalar('SELECT COUNT(*) AS n FROM public_channels'),
      verifiedMatches: scalar('SELECT COUNT(*) AS n FROM verified_matches'),
      negativeCache: scalar('SELECT COUNT(*) AS n FROM negative_cache'),
      pendingLookups: scalar('SELECT COUNT(*) AS n FROM pending_lookups'),
      byHash,
      updatedAt: now,
    };
  }
}

function sourceLabelForPath(filePath: string, used: Set<string>): string {
  const base = filePath.split(/[\\/]/).pop() ?? 'list';
  let label = base;
  let suffix = 2;
  while (used.has(label)) {
    label = `${base}#${suffix}`;
    suffix += 1;
  }
  used.add(label);
  return label;
}
