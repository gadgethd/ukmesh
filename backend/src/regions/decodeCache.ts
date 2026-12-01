import { createHash } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';

// One private tmpfs file per worker lifetime. Each slot holds a full digest
// and a region ordinal. Collisions evict hints without changing attribution.
const SLOTS = 1 << 19;
const WRITE_BATCH = 256;

export function createRegionDecodeCache(file: string | undefined, names: readonly string[],
  channelSecrets: readonly string[], decode: (raw: string) => string | null) {
  let db: DatabaseSync | undefined;
  let writes = 0;
  let hits = 0;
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
        write: db.prepare('INSERT OR REPLACE INTO decoded(slot,signature,region) VALUES (?,?,?)'),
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
      const slot = signature.readUInt32BE() % SLOTS;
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
        if (!writes) db.exec('BEGIN');
        statements.write.run(slot, signature, index);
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
