import { statfsSync } from 'node:fs';
import pg from 'pg';
import { PACKET_SCHEMA_SQL, physicalTable } from '../db/compression.js';
import { parseFrameProtocol } from '../mqtt/frameProtocol.js';

/**
 * Bounded backfill for frame_* columns on historical `mesh.packets` rows.
 *
 * Defaults to the newest three days and refuses to touch any compressed chunk
 * (eligibility starts three days after the chunk ends). Each batch is
 * selected by (time, observation_id) keyset order and updated in place.
 * Re-runnable: derived values are deterministic from raw_hex.
 *
 * Usage: node dist/tools/backfillFrameFields.js [--days=3] [--batch=2000]
 *        [--dry-run] [--min-free-gb=5]
 */

type Options = { days: number; batch: number; dryRun: boolean; minFreeGb: number };

function parseArgs(argv: string[]): Options {
  const options: Options = { days: 3, batch: 2000, dryRun: false, minFreeGb: 5 };
  for (const arg of argv) {
    if (arg === '--dry-run') options.dryRun = true;
    else if (arg.startsWith('--days=')) options.days = Number(arg.slice(7));
    else if (arg.startsWith('--batch=')) options.batch = Number(arg.slice(8));
    else if (arg.startsWith('--min-free-gb=')) options.minFreeGb = Number(arg.slice(14));
    else throw new Error(`unknown argument: ${arg}`);
  }
  if (!Number.isFinite(options.days) || options.days <= 0) throw new Error('--days must be > 0');
  if (!Number.isFinite(options.batch) || options.batch < 1 || options.batch > 20000) throw new Error('--batch must be 1..20000');
  if (!Number.isFinite(options.minFreeGb) || options.minFreeGb < 0) throw new Error('--min-free-gb must be >= 0');
  return options;
}

function freeGiB(path = '/'): number {
  const stats = statfsSync(path);
  return (Number(stats.bavail) * Number(stats.bsize)) / (1024 ** 3);
}

type Row = { time_text: string; observation_id: string; raw_hex: string };

async function main(): Promise<void> {
  const options = parseArgs(process.argv.slice(2));
  const databaseUrl = process.env['DATABASE_URL'];
  if (!databaseUrl) throw new Error('DATABASE_URL is required');

  const free = freeGiB();
  console.log(`[frame-backfill] free=${free.toFixed(2)}GiB min=${options.minFreeGb}GiB dry_run=${options.dryRun}`);
  if (!options.dryRun && free < options.minFreeGb) {
    throw new Error(`free disk below floor (${free.toFixed(2)} GiB < ${options.minFreeGb} GiB)`);
  }

  const pool = new pg.Pool({ connectionString: databaseUrl, max: 1 });
  const client = await pool.connect();
  try {
    const target = await physicalTable(client, { table: 'packets' });
    const cutoffResult = await client.query<{ cutoff: Date }>(
      "SELECT now() - ($1::int * interval '1 day') AS cutoff", [options.days],
    );
    const cutoff = cutoffResult.rows[0]!.cutoff;
    const compressed = await client.query<{ chunk_name: string }>(
      `SELECT chunk_name FROM timescaledb_information.chunks
        WHERE hypertable_schema = ${PACKET_SCHEMA_SQL} AND hypertable_name = 'packets'
          AND is_compressed AND range_end > $1
        ORDER BY range_start LIMIT 5`,
      [cutoff],
    );
    if (compressed.rowCount) {
      throw new Error(
        `window reaches compressed chunks (${compressed.rows.map((row) => row.chunk_name).join(', ')}); `
        + 'use a smaller --days value',
      );
    }

    let cursorTime: string | null = null;
    let cursorId: string | null = null;
    let scanned = 0;
    let parseable = 0;
    let malformed = 0;
    let batches = 0;

    for (;;) {
      const params: unknown[] = [cutoff, options.batch];
      let cursorSql = '';
      if (cursorTime && cursorId) {
        params.push(cursorTime, cursorId);
        cursorSql = ' AND (time, observation_id) < ($3::timestamptz, $4::uuid)';
      }
      const { rows } = await client.query<Row>(
        `SELECT time::text AS time_text, observation_id::text AS observation_id, raw_hex
           FROM mesh.packets
          WHERE time >= $1
            AND time <= now()
            AND observation_id IS NOT NULL
            AND raw_hex IS NOT NULL
            AND raw_hex <> ''
            ${cursorSql}
          ORDER BY time DESC, observation_id DESC
          LIMIT $2`,
        params,
      );
      if (rows.length === 0) break;

      const timeValues: string[] = [];
      const idValues: string[] = [];
      const destValues: (string | null)[] = [];
      const sourceValues: (string | null)[] = [];
      const senderValues: (string | null)[] = [];
      const versionValues: (number | null)[] = [];
      const cipherValues: (number | null)[] = [];

      for (const row of rows) {
        const fields = parseFrameProtocol(row.raw_hex);
        scanned += 1;
        if (!fields) {
          malformed += 1;
          continue;
        }
        parseable += 1;
        timeValues.push(row.time_text);
        idValues.push(row.observation_id);
        destValues.push(fields.destinationHash);
        sourceValues.push(fields.sourceHash);
        senderValues.push(fields.senderPublicKey);
        versionValues.push(fields.payloadVersion);
        cipherValues.push(fields.ciphertextBytes);
      }

      batches += 1;
      if (!options.dryRun && timeValues.length > 0) {
        // The query is in descending order. Avoid truncating the database's
        // microseconds by passing the selected timestamps straight back.
        const minTime = timeValues[timeValues.length - 1];
        const maxTime = timeValues[0];
        await client.query(
          `UPDATE ${target} AS p
              SET frame_dest_hash = v.dest,
                  frame_source_hash = v.src,
                  frame_sender_public_key = v.sender,
                  frame_payload_version = v.version,
                  frame_ciphertext_bytes = v.cipher
             FROM unnest(
                    $1::timestamptz[], $2::uuid[], $3::text[], $4::text[],
                    $5::text[], $6::smallint[], $7::int[]
                  ) AS v(t, oid, dest, src, sender, version, cipher)
            WHERE p.time = v.t AND p.observation_id = v.oid
              AND p.time >= $8::timestamptz AND p.time <= $9::timestamptz`,
          [timeValues, idValues, destValues, sourceValues, senderValues, versionValues, cipherValues,
           minTime, maxTime],
        );
      }

      const last = rows[rows.length - 1]!;
      cursorTime = last.time_text;
      cursorId = last.observation_id;
      if (batches % 25 === 0 || rows.length < options.batch) {
        console.log(
          `[frame-backfill] scanned=${scanned} parseable=${parseable} malformed=${malformed} `
          + `batches=${batches} through=${last.time_text}`,
        );
      }
      if (rows.length < options.batch) break;
    }

    console.log(
      `[frame-backfill] done scanned=${scanned} parseable=${parseable} malformed=${malformed} `
      + `batches=${batches} dry_run=${options.dryRun} free=${freeGiB().toFixed(2)}GiB`,
    );
  } finally {
    client.release();
    await pool.end();
  }
}

main().catch((error: unknown) => {
  console.error('[frame-backfill] failed:', error instanceof Error ? error.message : error);
  process.exitCode = 1;
});
