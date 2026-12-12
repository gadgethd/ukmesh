import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import pg from 'pg';
import { refreshNodeIdentityAliases } from './nodeIdentity.js';

const endpoint = process.env.TEST_INGEST_DATABASE_URL;

test('identity refresh publishes a validated generation and reuses only fresh, matching results', {skip: endpoint ? false : 'owned PostgreSQL required', timeout: 30000}, async (t) => {
  assert.ok(['localhost', '127.0.0.1'].includes(new URL(endpoint!).hostname));
  const schema = `identity_refresh_${process.pid}`;
  const admin = new pg.Pool({connectionString: endpoint});
  await admin.query(`CREATE SCHEMA ${schema}`);
  const pool = new pg.Pool({connectionString: endpoint, options: `-c search_path=${schema},public`, max: 2});
  t.after(async () => {
    await pool.end();
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
    // The post-move relations live in the shared database, so leaving them
    // behind makes the next suite's own `CREATE TABLE core.node_identity_aliases`
    // collide. Drop exactly what this fixture created.
    await admin.query(`DROP TABLE IF EXISTS core.nodes, core.node_status_samples, mesh.packets,
      core.node_identity_aliases, core.node_identity_match_evidence,
      core.node_identity_refresh_state, ops.public_visibility_state CASCADE`);
    await admin.end();
  });
  await pool.query(`CREATE SCHEMA IF NOT EXISTS core; CREATE SCHEMA IF NOT EXISTS mesh; CREATE SCHEMA IF NOT EXISTS ops;
    CREATE TABLE IF NOT EXISTS core.node_identity_refresh_state (
    singleton boolean primary key default true check (singleton),
    algorithm_version integer not null check (algorithm_version > 0),
    visibility_generation bigint not null,
    completed_at timestamptz not null,
    result jsonb not null);
    -- The refresh reads the post-move relations, so the fixture has to provide
    -- them under their core/mesh names rather than the pre-move public ones.
    CREATE TABLE IF NOT EXISTS core.nodes(node_id text,name text,lat float,lon float,role int,advert_count int,last_seen timestamptz,network text,hardware_model text,firmware_version text);
    CREATE TABLE IF NOT EXISTS core.node_status_samples(node_id text,time timestamptz);
    CREATE TABLE IF NOT EXISTS mesh.packets(rx_node_id text,src_node_id text,packet_type int,time timestamptz);
    CREATE TABLE IF NOT EXISTS ops.public_visibility_state(singleton boolean primary key, generation bigint);
    CREATE TABLE IF NOT EXISTS core.node_identity_aliases(source_node_id text primary key,canonical_node_id text,confidence text,reason text,evidence jsonb,source_kind text,updated_at timestamptz);
    CREATE TABLE IF NOT EXISTS core.node_identity_match_evidence(node_a_id text,node_b_id text,decision text,confidence text,reason text,evidence jsonb,source_kind text,updated_at timestamptz,score int,primary key(node_a_id,node_b_id));
    TRUNCATE core.nodes, core.node_status_samples, mesh.packets, core.node_identity_aliases,
             core.node_identity_match_evidence, core.node_identity_refresh_state;
    DELETE FROM ops.public_visibility_state;
    INSERT INTO ops.public_visibility_state VALUES(true,1);`);
  const migration = fs.readFileSync(new URL('./migrations/069_node_identity_refresh_state.sql', import.meta.url), 'utf8');
  await pool.query('BEGIN'); await pool.query(migration); await pool.query('COMMIT');
  await pool.query(`INSERT INTO core.nodes(node_id,name,role,network) VALUES($1,'Unambiguous fixture',2,'ukmesh')`,['A'.repeat(64)]);
  const first = await refreshNodeIdentityAliases(pool, {maxAgeMs:1800000});
  assert.equal(first.nodesConsidered,1); assert.equal(first.reusedRecentRefresh,undefined);
  const second = await refreshNodeIdentityAliases(pool, {maxAgeMs:1800000});
  assert.equal(second.reusedRecentRefresh,true);
  await pool.query('UPDATE ops.public_visibility_state SET generation=2');
  const changed = await refreshNodeIdentityAliases(pool, {maxAgeMs:1800000});
  assert.equal(changed.reusedRecentRefresh,undefined);
  // Hold the refresh open after an actual evidence write. Another session can
  // persist a packet under the ingest visibility fence, then advance privacy.
  await pool.query(`INSERT INTO core.nodes(node_id,name,role,network)
    VALUES($1,'Unambiguous fixture',2,'ukmesh')`, ['B'.repeat(64)]);
  await pool.query(`INSERT INTO core.node_identity_match_evidence
    (node_a_id,node_b_id,source_kind,updated_at) VALUES ($1,$2,'automatic',NOW()-INTERVAL '1 day')`,
    ['C'.repeat(64),'D'.repeat(64)]);
  let stagedEvidence = false;
  const intercepted = {connect: async () => {
    const client = await pool.connect();
    return {
      query: async (sql: string, params?: unknown[]) => {
        const result = await client.query(sql, params);
        if (sql.includes('INSERT INTO core.node_identity_match_evidence') && !stagedEvidence) {
          stagedEvidence = true;
          const writer = await pool.connect();
          try {
            await writer.query('BEGIN');
            await writer.query('SELECT generation FROM ops.public_visibility_state WHERE singleton FOR SHARE NOWAIT');
            await writer.query(`INSERT INTO mesh.packets(rx_node_id,packet_type,time) VALUES ('fixture',4,NOW())`);
            await writer.query('COMMIT');
            await writer.query('UPDATE ops.public_visibility_state SET generation=3');
          } catch (error) {
            await writer.query('ROLLBACK');
            throw error;
          } finally {
            writer.release();
          }
        }
        return result;
      },
      release: (destroy?: boolean) => client.release(destroy),
    };
  }};
  await assert.rejects(refreshNodeIdentityAliases(intercepted), /visibility changed/);
  assert.equal(stagedEvidence, true);
  assert.deepEqual((await pool.query('SELECT node_a_id,node_b_id FROM core.node_identity_match_evidence')).rows,
    [{node_a_id: 'C'.repeat(64),node_b_id: 'D'.repeat(64)}]);
  assert.equal((await pool.query(`SELECT COUNT(*)::int AS n FROM mesh.packets WHERE rx_node_id='fixture'`)).rows[0].n,1);
  assert.equal((await pool.query('SELECT visibility_generation::text generation FROM core.node_identity_refresh_state')).rows[0].generation,'2');
  assert.equal((await pool.query("SELECT COUNT(*)::int n FROM pg_locks WHERE locktype='advisory' AND pid<>pg_backend_pid() AND objid = ((hashtext('meshcore-node-identity-refresh')::bigint & 4294967295)::oid) AND objsubid=1 AND database=(SELECT oid FROM pg_database WHERE datname=current_database())")).rows[0].n,0);

  const [a, b, c, d] = ['A', 'B', 'C', 'D'].map(value => value.repeat(64));
  await pool.query(`INSERT INTO core.node_identity_match_evidence
    (node_a_id,node_b_id,source_kind,decision,updated_at) VALUES
      ($1,$2,'automatic','seed',NOW()-INTERVAL '1 day'),
      ($1,$3,'manual','manual',NOW()-INTERVAL '1 day')`, [a, b, c]);
  await pool.query(`CREATE TABLE ${schema}.evidence_deletions (node_a_id text, node_b_id text);
    CREATE FUNCTION ${schema}.record_evidence_deletion() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        INSERT INTO ${schema}.evidence_deletions VALUES (OLD.node_a_id, OLD.node_b_id);
        RETURN OLD;
      END
    $$;
    CREATE TRIGGER record_evidence_deletion AFTER DELETE ON core.node_identity_match_evidence
      FOR EACH ROW EXECUTE FUNCTION ${schema}.record_evidence_deletion()`);
  await refreshNodeIdentityAliases(pool);
  assert.deepEqual((await pool.query(`SELECT node_a_id,node_b_id,source_kind,decision
    FROM core.node_identity_match_evidence ORDER BY node_a_id,node_b_id`)).rows, [
    {node_a_id: a, node_b_id: b, source_kind: 'automatic', decision: 'ambiguous'},
    {node_a_id: a, node_b_id: c, source_kind: 'manual', decision: 'manual'},
  ]);
  assert.deepEqual((await pool.query(`SELECT * FROM ${schema}.evidence_deletions`)).rows,
    [{node_a_id: c, node_b_id: d}]);

  await pool.query(`INSERT INTO core.nodes(node_id,name,role,network)
    SELECT lpad(to_hex(i),64,'0'),'Batched fixture repeater',2,'ukmesh'
    FROM generate_series(1,24) i`);
  const batchSizes: number[] = [];
  const recordingPool = {
    connect: async () => {
      const client = await pool.connect();
      return {
        query: async (sql: string, params?: unknown[]) => {
          const result = await client.query(sql, params);
          if (sql.includes('INSERT INTO core.node_identity_match_evidence')) {
            batchSizes.push(params!.length / 9);
            if (batchSizes.length === 2) {
              await pool.query('UPDATE ops.public_visibility_state SET generation=4');
            }
          }
          return result;
        },
        release: (destroy?: boolean) => client.release(destroy),
      };
    },
  };
  await assert.rejects(refreshNodeIdentityAliases(recordingPool), /visibility changed/);
  assert.deepEqual(batchSizes, [250, 27]);
  assert.equal((await pool.query('SELECT COUNT(*)::int n FROM core.node_identity_match_evidence')).rows[0].n, 2);
  const published = await refreshNodeIdentityAliases(pool);
  assert.equal(published.ambiguousPairs, 277);
  assert.equal(published.acceptedPairs, 0);
  assert.equal((await pool.query('SELECT COUNT(*)::int n FROM core.node_identity_match_evidence')).rows[0].n, 278);
});
