import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import test from 'node:test';

const require = createRequire(new URL('../../backend/package.json', import.meta.url));
const { Client } = require('pg');
const endpoint = process.env.BEACON_PROJECTION_TEST_DATABASE_URL;

test('the native Beacon projection runs under the dedicated destination role', {
  skip: !endpoint && 'requires the owned Beacon fixture server', timeout: 75_000,
}, async () => {
  const url = new URL(endpoint);
  assert.equal(url.hostname, '127.0.0.1');
  assert.equal(url.port, '5435');
  const token = randomUUID().replaceAll('-', '');
  const database = 'lean_verify_' + token;
  const role = 'audit_projection_' + token;
  const password = randomUUID();
  const schema = readFileSync(process.env.BEACON_TEST_PROJECTION_SCHEMA ??
    new URL('../../third_party/beacon-server/internal/publicprojection/schema.sql', import.meta.url), 'utf8');
  const admin = new Client({connectionString: url.href});
  const fixtureURL = new URL(url);
  fixtureURL.pathname = '/' + database;
  const owner = new Client({connectionString: fixtureURL.href});
  await admin.connect();
  let created = false;
  let createdRole = false;
  try {
    await admin.query('CREATE DATABASE ' + database);
    created = true;
    await admin.query(`COMMENT ON DATABASE ${database} IS 'ukmesh-owned-fixture:${token}'`);
    await admin.query(`CREATE ROLE ${role} LOGIN NOINHERIT PASSWORD '${password}'`);
    createdRole = true;
    await owner.connect();
    await owner.query(schema);
    await owner.query(`REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT USAGE ON SCHEMA ukmesh_public TO ${role};
      GRANT SELECT,UPDATE ON ukmesh_public.state TO ${role};
      GRANT SELECT,INSERT,UPDATE ON ukmesh_public.channels TO ${role};
      GRANT SELECT,INSERT,DELETE ON ukmesh_public.messages, ukmesh_public.observations TO ${role};
      GRANT USAGE ON ALL SEQUENCES IN SCHEMA ukmesh_public TO ${role}`);
    const reader = new URL(fixtureURL);
    reader.username = role;
    reader.password = password;
    for (const [binary, name] of [
      [process.env.BEACON_TEST_LISTENER_BINARY, 'TestProjectionStartupOwnedFixture'],
      [process.env.BEACON_TEST_PROJECTION_BINARY, 'TestProjectionOwnedPostgresIntegration'],
    ]) {
      assert.ok(binary, 'requires test binaries compiled from the candidate Beacon checkout');
      const result = spawnSync(binary, ['-test.run=^' + name + '$', '-test.v'], {encoding: 'utf8',
        timeout: 30_000, env: {BEACON_PUBLIC_PROJECTION_FIXTURE_URL: reader.href}});
      assert.ifError(result.error);
      assert.equal(result.status, 0, name + ' failed');
      assert.match(result.stdout, new RegExp('--- PASS: ' + name + '\\b'));
    }
  } finally {
    try {
      await owner.end();
      if (created) await admin.query('DROP DATABASE ' + database);
      if (createdRole) await admin.query('DROP ROLE ' + role);
    } finally { await admin.end(); }
  }
});
