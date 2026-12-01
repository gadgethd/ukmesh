import { createHash } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';

// One private tmpfs file per worker lifetime. Each slot holds a full digest
// and a region ordinal. Sparse 32-bit slots avoid premature eviction while
// the row and page limits bound the private file.
const MAX_ENTRIES = 1 << 19;
const WRITE_BATCH = 256;

export function createRegionDecodeCache(file: string | undefined, names: readonly string[],
  channelSecrets: readonly string[], decode: (raw: string) => string | null) {
  let db: DatabaseSync | undefined;
  let writes = 0;
  let hits = 0;
  let entries = 0;
  let dataVersion: number | undefined;
  function disable() {
    console.warn('[regions] temporary decode cache unavailable');
    try { db?.close(); } catch { /* Discard the optional cache. */ }
    db = undefined;
  }
  function open() {
    if (!file) return;
    try {
      db = new DatabaseSync(file);
      db.exec(`PRAGMA page_size=4096; PRAGMA max_page_count=8192; PRAGMA cache_size=-1024;
        CREATE TABLE IF NOT EXISTS decoded (
          slot INTEGER PRIMARY KEY, signature BLOB NOT NULL, region INTEGER NOT NULL
        )`);
      return {
        read: db.prepare('SELECT region FROM decoded WHERE slot=? AND signature=?'),
        insert: db.prepare('INSERT OR IGNORE INTO decoded(slot,signature,region) VALUES (?,?,?)'),
        replace: db.prepare('UPDATE decoded SET signature=?, region=? WHERE slot=?'),
        version: db.prepare('PRAGMA data_version'),
        size: db.prepare('SELECT count(*) AS entries FROM decoded'),
        prune: db.prepare(`DELETE FROM decoded WHERE slot IN
          (SELECT slot FROM decoded WHERE slot >= ? ORDER BY slot LIMIT ${WRITE_BATCH})`),
      };
    } catch { disable(); }
  }
  const statements = open();
  const namespace = createHash('sha256').update(JSON.stringify([1, names, channelSecrets])).digest();
  const ordinals = new Map(names.map((name, i) => [name, i + 1]));
  return {
    resolve(raw: string): string | null {
      if (!db || !statements) return decode(raw);
      const signature = createHash('sha256').update(namespace).update(raw).digest();
      const slot = signature.readUInt32BE();
      try {
        const found = statements.read.get(slot, signature)?.region;
        if (typeof found === 'number' && Number.isInteger(found) && found >= 0 && found <= names.length) {
          hits++;
          return found === 0 ? null : names[found - 1]!;
        }
      } catch { disable(); return decode(raw); }

      const region = decode(raw);
      const index = region === null ? 0 : ordinals.get(region);
      if (index === undefined) return region;
      try {
        if (!writes) {
          db.exec('BEGIN IMMEDIATE');
          const version = Number(statements.version.get()?.data_version);
          if (dataVersion !== version) {
            entries = Number(statements.size.get()?.entries);
            dataVersion = version;
          }
        }
        if (entries >= MAX_ENTRIES) {
          // Evict a bounded slice near this digest, wrapping past the last slot.
          const removed = statements.prune.run(slot).changes || statements.prune.run(0).changes;
          entries -= Number(removed);
        }
        if (statements.insert.run(slot, signature, index).changes) entries++;
        else statements.replace.run(signature, index, slot);
        if (++writes === WRITE_BATCH) { db.exec('COMMIT'); writes = 0; }
      } catch { disable(); }
      return region;
    },
    close() {
      if (!db) return;
      try {
        if (writes) db.exec('COMMIT');
        db.close();
        db = undefined;
        console.log(`[regions] reused ${hits} scoped packet decodes`);
      } catch { disable(); }
    },
  };
}
