import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { loadMigrationFiles } from './migrations.js';
import { runOnlineMigration } from './onlineMigration.js';

const url = process.env.TEST_INGEST_DATABASE_URL;
test('staged packet indexes survive retries on regular and Timescale tables', { skip: !url }, async () => {
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  try {
    const hasTimescale = (await admin.query("SELECT 1 FROM pg_available_extensions WHERE name='timescaledb'")).rowCount === 1;
    for (const hypertable of hasTimescale ? [false, true] : [false]) {
      const database = 'ukmesh_stage_' + randomUUID().replaceAll('-', '');
      await admin.query('CREATE DATABASE ' + database);
      const target = new URL(url!);
      target.pathname = '/' + database;
      const pool = new pg.Pool({ connectionString: target.toString() });
      try {
        const client = await pool.connect();
        try {
          await client.query(`CREATE SCHEMA core; CREATE SCHEMA mesh; CREATE EXTENSION pg_trgm;
            CREATE TABLE core.nodes(node_id text, name text, iata text);
            CREATE TABLE mesh.packets(rx_node_id text, src_node_id text, time timestamptz NOT NULL,
                 network text, visibility_ok boolean, is_private boolean, packet_type int, hop_count int)`);
          if (hypertable) {
            await client.query("CREATE EXTENSION IF NOT EXISTS timescaledb");
            await client.query("SELECT create_hypertable('mesh.packets','time',chunk_time_interval => interval '1 day')");
          }
          await client.query(`INSERT INTO mesh.packets SELECT 'rx','src',now()-i*interval '6 hours',
                'fixture',true,false,5,2 FROM generate_series(1,20) i`);
          const [lookup, locality, candidates, messages, hops] = loadMigrationFiles().filter(m => /^(143|153|155|156|164)_/.test(m.name));
          assert.ok(lookup && locality && candidates && messages && hops);
          await client.query('CREATE INDEX packets_observer_source_time_idx ON mesh.packets (network)');
          await assert.rejects(runOnlineMigration(client, lookup), /Conflicting index/);
          await client.query('DROP INDEX mesh.packets_observer_source_time_idx');
          const reader = await pool.connect();
          try {
            await reader.query('BEGIN');
            await reader.query('LOCK TABLE core.nodes IN ACCESS SHARE MODE');
            // A CLUSTER rewrite would conflict with this ordinary reader.
            assert.equal(await runOnlineMigration(client, locality), true);
          } finally {
            await reader.query('ROLLBACK');
            reader.release();
          }
          if (!hypertable) {
            const writer = await pool.connect();
            try {
              await writer.query('BEGIN');
              await writer.query("INSERT INTO mesh.packets(time) VALUES (now())");
              await client.query("SET lock_timeout='200ms'");
              await assert.rejects(runOnlineMigration(client, lookup), /timeout/);
              assert.equal((await client.query('SHOW lock_timeout')).rows[0].lock_timeout, '200ms');
            } finally {
              await writer.query('ROLLBACK');
              writer.release();
            }
          }
          for (const migration of [lookup, locality, candidates, messages, hops]) {
            assert.equal(await runOnlineMigration(client, migration), true);
            // The process can exit after DDL and before its ledger insert.
            assert.equal(await runOnlineMigration(client, migration), true);
          }
          const indexes = await client.query(`SELECT indisvalid FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
            WHERE c.relname=ANY($1::text[])`, [['packets_observer_source_time_idx','packets_observer_public_source_idx','nodes_literal_search_idx','idx_packets_message_time','packets_public_hop_rank_idx']]);
          assert.equal(indexes.rowCount, 5);
          assert.ok(indexes.rows.every(row => row.indisvalid));
          assert.equal((await client.query('SELECT count(*) FROM mesh.packets')).rows[0].count, '20');
        } finally { client.release(); }
      } finally { await pool.end(); await admin.query('DROP DATABASE ' + database); }
    }
  } finally { await admin.end(); }
});
