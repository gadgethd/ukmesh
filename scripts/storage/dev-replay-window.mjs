#!/usr/bin/env node
// A ledger cannot tell us which messages never reached it. Compare archive
// events to a bounded read-only snapshot without printing frames or identities.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createReadStream, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { createInterface } from 'node:readline';
import { createGunzip } from 'node:zlib';

const require = createRequire(new URL('../../backend/package.json', import.meta.url));
const { Client } = require('pg');
const input = new URL('../../plans/lean-runtime/runtime/replay/input/', import.meta.url);
const limit = 100_000;

function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (!value || typeof value !== 'object') return value;
  return Object.fromEntries(Object.keys(value).sort().map(k => [k, canonical(value[k])]));
}

function hash(fields) {
  return createHash('sha256').update(JSON.stringify(fields)).digest('hex');
}

function signal(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  assert(Number.isFinite(n), 'unexpected archive signal');
  return n;
}

function compare(source, database) {
  const remaining = new Map();
  for (const key of source) remaining.set(key, (remaining.get(key) || 0) + 1);
  let matched = 0;
  for (const key of database) {
    const count = remaining.get(key);
    if (!count) continue;
    remaining.set(key, count - 1);
    ++matched;
  }
  return { expected: source.length, distinct: remaining.size, stored: database.length, matched,
    missing: source.length - matched, additional: database.length - matched };
}

async function run() {
  const [start, stop, from, until, mode, ...rest] = process.argv.slice(2);
  const after = Number(start), through = Number(stop);
  const manifest = JSON.parse(readFileSync(new URL('manifest.json', input), 'utf8'));
  assert(Number.isSafeInteger(after) && after >= 0 && Number.isSafeInteger(through)
    && through > after && through <= manifest.events && through - after <= limit,
  'expected two cursors in the same archive cycle');
  assert(!rest.length && ['exact', 'coverage'].includes(mode) && [from, until].every(v => v?.endsWith('Z'))
    && Date.parse(until) > Date.parse(from) && Date.parse(until) - Date.parse(from) <= 7_200_000,
  'expected AFTER_CURSOR THROUGH_CURSOR FROM_UTC UNTIL_UTC exact|coverage (maximum two hours)');
  const url = new URL(process.env.MESHCORE_MIGRATE_DATABASE_URL);
  assert(['postgres:', 'postgresql:'].includes(url.protocol) && ['127.0.0.1', 'localhost'].includes(url.hostname)
    && url.port === '5433' && url.pathname === '/meshcore' && !url.search,
  'requires the original loopback Dev sample');

  const packets = [], statuses = [];
  const file = createReadStream(new URL('events.jsonl.gz', input));
  const stream = file.pipe(createGunzip());
  file.once('error', error => stream.destroy(error));
  let cursor = 0;
  try {
    for await (const line of createInterface({ input: stream, crlfDelay: Infinity })) {
      if (++cursor <= after) continue;
      const [, topic, body] = JSON.parse(line);
      const receiver = body.origin_id.toUpperCase();
      if (topic.endsWith('/packets')) {
        packets.push(hash([topic, receiver, body.raw.toUpperCase(), signal(body.RSSI), signal(body.SNR)]));
      } else {
        assert(topic.endsWith('/status') && body.status?.toLowerCase() !== 'offline',
          'only packet and persisted status archives are supported');
        statuses.push(hash([receiver, body.status, canonical(body.stats)]));
      }
      if (cursor === through) break;
    }
  } finally {
    file.destroy();
    stream.destroy();
  }
  assert(cursor === through, 'truncated Dev archive');

  const db = new Client({ connectionString: url.href, application_name: 'ukmesh-storage-window',
    connectionTimeoutMillis: 20_000, statement_timeout: 120_000 });
  try {
    await db.connect();
    await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const range = ' WHERE time >= $1::timestamptz AND time < $2::timestamptz LIMIT $3';
    const bounds = [from, until, limit + 1];
    const p = await db.query('SELECT topic,upper(rx_node_id) receiver,upper(raw_hex) raw,rssi,snr FROM mesh.packets' + range, bounds);
    const s = await db.query('SELECT upper(node_id) receiver,status,stats FROM core.node_status_samples' + range, bounds);
    await db.query('ROLLBACK');
    assert(p.rowCount <= limit && s.rowCount <= limit, 'narrow the database interval');
    const result = {
      mode, after, through, from, until,
      packets: compare(packets, p.rows.map(r => hash([r.topic, r.receiver, r.raw, r.rssi, r.snr]))),
      statuses: compare(statuses, s.rows.map(r => hash([r.receiver, r.status, canonical(r.stats)]))),
    };
    console.log(JSON.stringify(result));
    for (const check of [result.packets, result.statuses]) {
      if (check.missing || (mode === 'exact' && check.additional)) process.exitCode = 1;
    }
  } finally {
    await db.end();
  }
}

run().catch(error => {
  // A parser or driver error may contain private data.
  console.error(error.code === 'ERR_ASSERTION' ? error.message : 'Dev archive check failed');
  process.exitCode = 2;
});
