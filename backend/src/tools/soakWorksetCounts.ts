import { createHash } from 'node:crypto';

export const SOAK_COUNTER_DEADLINE_MS = 30_000;
export type SoakTotals = { packets: number; paths: number; facts: number; ledger: number };

const wanted = `wanted AS MATERIALIZED (
  SELECT DISTINCT packet_hash FROM unnest($1::text[]) AS input(packet_hash)
)`;

// Let PostgreSQL choose one scan of each eligible chunk for large hash sets.
// The parent rows also establish whether any child keys can possibly match.
const parentKeys = (since: string) => `observations AS MATERIALIZED (
  SELECT p.time, p.packet_hash, p.network, p.rx_node_id, p.topic, p.observation_id
    FROM mesh.packets p
    WHERE p.packet_hash = ANY($1::text[]) AND (${since}::timestamptz IS NULL OR p.time >= ${since}::timestamptz)
), path_keys AS MATERIALIZED (
  SELECT DISTINCT time, packet_hash, network, COALESCE(rx_node_id,'') AS rx_node_id, topic FROM observations
), observation_keys AS MATERIALIZED (
  SELECT DISTINCT observation_id, packet_hash, network FROM observations WHERE observation_id IS NOT NULL
)`;

// The redundant lower bound lets PostgreSQL exclude old path chunks before joining.
const parentPaths = (since: string) => `path_keys k JOIN mesh.packet_paths p
  ON p.time=k.time AND p.packet_hash=k.packet_hash AND p.network=k.network
    AND COALESCE(p.rx_node_id,'')=k.rx_node_id AND p.topic=k.topic
    AND (${since}::timestamptz IS NULL OR p.time >= ${since}::timestamptz)`;
const parentFacts = `observation_keys k JOIN mesh.multibyte_path_facts f
  ON f.observation_id=k.observation_id AND f.packet_hash=k.packet_hash AND f.network=k.network`;
const parentLedger = `observation_keys k JOIN mesh.ingest_observation_ledger l
  ON l.observation_id=k.observation_id AND l.packet_hash=k.packet_hash AND l.network=k.network`;

/** Exact persisted children of each owned packet observation. */
export const SOAK_WORKSET_COUNTS_SQL = `WITH ${parentKeys('$2')}
SELECT observed.packets,
  CASE WHEN observed.packets > 0 THEN (SELECT count(*)::integer FROM ${parentPaths('$2')}) ELSE 0 END AS paths,
  CASE WHEN observed.packets > 0 THEN (SELECT count(*)::integer FROM ${parentFacts}) ELSE 0 END AS facts,
  CASE WHEN observed.packets > 0 THEN (SELECT count(*)::integer FROM ${parentLedger}) ELSE 0 END AS ledger
FROM (SELECT count(*)::integer AS packets FROM observations) observed`;

const parentAuditCounts = `${parentKeys('$4')}, packet_counts AS (
  SELECT packet_hash, count(*)::integer AS n, count(DISTINCT topic)::integer AS observers
    FROM observations GROUP BY packet_hash
), paths AS (
  SELECT k.packet_hash, count(*)::integer AS n FROM ${parentPaths('$4')} GROUP BY k.packet_hash
), facts AS (
  SELECT k.packet_hash, count(*)::integer AS n FROM ${parentFacts} GROUP BY k.packet_hash
), ledger AS (
  SELECT k.packet_hash, count(*)::integer AS n FROM ${parentLedger} GROUP BY k.packet_hash
)`;

// Reuse one hash relation across the four independent tables and their partitions.
const globalAuditCounts = (packetSource: string) => `packet_counts AS (
  SELECT packet_hash, count(*)::integer AS n, count(DISTINCT topic)::integer AS observers
    FROM ${packetSource} JOIN wanted USING (packet_hash) GROUP BY packet_hash
), paths AS (
  SELECT packet_hash, count(*)::integer AS n
    FROM mesh.packet_paths JOIN wanted USING (packet_hash) GROUP BY packet_hash
), facts AS (
  SELECT packet_hash, count(*)::integer AS n
    FROM mesh.multibyte_path_facts JOIN wanted USING (packet_hash) GROUP BY packet_hash
), ledger AS (
  SELECT packet_hash, count(*)::integer AS n
    FROM mesh.ingest_observation_ledger JOIN wanted USING (packet_hash) GROUP BY packet_hash
)`;

const auditSQL = (counts: string) => `WITH ${wanted}, ${counts}, per_hash AS (
  SELECT w.packet_hash, a.packet_hash IS NOT NULL AS expects_path,
    1 + (multi.packet_hash IS NOT NULL)::integer AS expected_observers,
    coalesce(p.observers,0) AS observers, coalesce(p.n,0) AS packets, coalesce(t.n,0) AS paths,
    coalesce(f.n,0) AS facts, coalesce(l.n,0) AS ledger
  FROM wanted w
  LEFT JOIN (SELECT DISTINCT unnest($2::text[]) AS packet_hash) a USING(packet_hash)
  LEFT JOIN (SELECT DISTINCT unnest($3::text[]) AS packet_hash) multi USING(packet_hash)
  LEFT JOIN packet_counts p USING(packet_hash)
  LEFT JOIN paths t USING(packet_hash)
  LEFT JOIN facts f USING(packet_hash)
  LEFT JOIN ledger l USING(packet_hash)
), mismatches AS MATERIALIZED (
  SELECT packet_hash, packets, paths, facts, ledger, observers, expected_observers FROM per_hash
  WHERE packets <> expected_observers OR observers <> expected_observers OR ledger <> expected_observers
    OR paths <> expects_path::integer OR facts <> expects_path::integer
)
SELECT coalesce(sum(packets),0)::integer AS packets, coalesce(sum(paths),0)::integer AS paths,
  coalesce(sum(facts),0)::integer AS facts, coalesce(sum(ledger),0)::integer AS ledger,
  (SELECT count(*)::integer FROM mismatches) AS mismatch_count,
  (SELECT coalesce(json_agg(m), '[]'::json) FROM
    (SELECT * FROM mismatches ORDER BY packet_hash LIMIT 20) m) AS mismatches
FROM per_hash`;

/** Timed reconciliation prunes to the publication window and uses child-key indexes. */
export const SOAK_PARENT_AUDIT_SQL = auditSQL(parentAuditCounts);

/** Independent reconciliation finds children without a matching packet parent. */
export const SOAK_HASH_AUDIT_SQL = auditSQL(globalAuditCounts('mesh.packets'));

// At the 40-minute workload size, one scan of packet hashes and topics was faster
// than probing each historical partition for each hash. OFFSET 0 keeps that
// projection independent of the join. Every partition remains in scope.
const LARGE_AUDIT_HASH_COUNT = 72_000;
export const SOAK_LARGE_HASH_AUDIT_SQL = auditSQL(globalAuditCounts(
  '(SELECT packet_hash, topic FROM mesh.packets OFFSET 0) all_packets',
));


const hashPattern = /^[0-9A-Fa-f]{64}$/;

function sortedDistinct(hashes: string[]): string[] {
  hashes.sort();
  let size = 0;
  for (const hash of hashes) {
    if (!size || hashes[size - 1] !== hash) hashes[size++] = hash;
  }
  hashes.length = size;
  return hashes;
}

function canonicalHashes(hashes: string[]): string[] {
  return sortedDistinct(hashes.map(hash => {
    if (!hashPattern.test(hash)) throw new Error('invalid soak workset packet hash');
    return hash.toUpperCase();
  }));
}

function worksetDigest(hashes: string[]): string {
  const digest = createHash('sha256').update('[');
  for (let offset = 0; offset < hashes.length; offset += 256) {
    if (offset) digest.update(',');
    digest.update('"' + hashes.slice(offset, offset + 256).join('","') + '"');
  }
  return digest.update(']').digest('hex');
}

// pg builds a quoted text[] parameter one element at a time. Fixed-width
// hexadecimal IDs need no escaping. Keep its exact wire text in one allocation.
export function soakHashArrayParameter(hashes: readonly string[]): string {
  if (!hashes.length) return '{}';
  const bytes = Buffer.allocUnsafe(67 * hashes.length + 1);
  let pos = 0;
  bytes[pos++] = 123; // {
  for (const hash of hashes) {
    if (typeof hash !== 'string' || !hashPattern.test(hash)) throw new Error('invalid soak workset packet hash');
    if (pos > 1) bytes[pos++] = 44; // ,
    bytes[pos++] = 34; // "
    pos += bytes.write(hash, pos, 64, 'ascii');
    bytes[pos++] = 34;
  }
  bytes[pos] = 125; // }
  return bytes.toString('ascii');
}

export function soakWorkset(ackHashes: string[], auxiliaryHashes: string[] = []) {
  const ack = canonicalHashes(ackHashes), auxiliary = canonicalHashes(auxiliaryHashes);
  const hashes = auxiliary.length ? sortedDistinct(ack.concat(auxiliary)) : ack;
  return { hashes, ackHashes: ack, countsScope: { kind:'owned-packet-derived-observation-workset-v1',
    hashCount:hashes.length,ackHashCount:ack.length,auxiliaryHashCount:auxiliary.length,
    sha256:worksetDigest(hashes),
    description:'All packet observations for owned ACK and auxiliary hashes; paths by distinct natural key; facts/ledger by parent observation UUID plus hash/network. Independent orphan UUID rows without packet parents are outside this scope. Not global totals.' } };
}

type Query = (sql: string, params: unknown[]) => Promise<{ rows: unknown[] }>;
const totalKeys = ['packets', 'paths', 'facts', 'ledger'] as const;

export async function countSoakWorkset(query: Query, hashes: string[], options: {
  since?: Date; now?: () => number;
} = {}): Promise<SoakTotals> {
  return totals(await checkedRow(query, SOAK_WORKSET_COUNTS_SQL, [hashes, options.since ?? null],
    options.now ?? (() => performance.now())));
}

export async function auditSoakWorksetHashes(query: Query, hashes: string[], ackHashes: string[],
  dualObserverHashes: string[], now = () => performance.now()) {
  const sql = hashes.length >= LARGE_AUDIT_HASH_COUNT ? SOAK_LARGE_HASH_AUDIT_SQL : SOAK_HASH_AUDIT_SQL;
  return audit(query, sql, [hashes, ackHashes, dualObserverHashes], hashes.length, now);
}

export async function auditSoakWorksetParents(query: Query, hashes: string[], ackHashes: string[],
  dualObserverHashes: string[], since: Date, now = () => performance.now()) {
  return audit(query, SOAK_PARENT_AUDIT_SQL, [hashes, ackHashes, dualObserverHashes, since], hashes.length, now);
}

async function audit(query: Query, sql: string, parameters: unknown[], worksetSize: number, now: () => number) {
  const row = await checkedRow(query, sql, parameters, now);
  const mismatchCount = row['mismatch_count'];
  const mismatches = row['mismatches'];
  if (typeof mismatchCount !== 'number' || !Number.isSafeInteger(mismatchCount) || mismatchCount < 0
    || mismatchCount > worksetSize || !Array.isArray(mismatches) || mismatches.length !== Math.min(mismatchCount, 20)) {
    throw new Error('owned soak audit returned invalid reconciliation');
  }
  return { totals: totals(row), mismatchCount, mismatches };
}

async function checkedRow(query: Query, sql: string, params: unknown[], now: () => number): Promise<Record<string, unknown>> {
  const began = now();
  const result = await query(sql, params);
  if (now() - began > SOAK_COUNTER_DEADLINE_MS) throw new Error('owned soak counter exceeded30-second logical deadline');
  return (result.rows[0] ?? {}) as Record<string, unknown>;
}

function totals(row: Record<string, unknown>): SoakTotals {
  const result = {} as SoakTotals;
  for (const key of totalKeys) {
    const value = row[key];
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
      throw new Error('owned soak counter returned invalid exact totals');
    }
    result[key] = value;
  }
  return result;
}
