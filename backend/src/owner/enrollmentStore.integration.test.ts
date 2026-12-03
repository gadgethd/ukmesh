import assert from 'node:assert/strict';
import { generateKeyPairSync, sign } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import pg from 'pg';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';

test('device challenges bind the session, expire and serialize competing exact-key claims', {
  skip: !process.env['TEST_OWNER_DATABASE_URL'] && 'TEST_OWNER_DATABASE_URL required',
}, async t => {
  const admin = new URL(process.env['TEST_OWNER_DATABASE_URL']!);
  admin.pathname = '/postgres';
  const fixture = await createDisposableDatabase(t, admin.href, 'mqtt_enroll');
  const client = new pg.Client({ connectionString: fixture.url });
  await client.connect();
  fixture.addCleanup(() => client.end());
  await client.query(readFileSync(new URL('../db/owner-auth.sql', import.meta.url), 'utf8'));
  const directory = mkdtempSync(join(tmpdir(), 'ukmesh-enroll-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  process.env['DATABASE_URL'] = process.env['OWNER_DATABASE_URL'] = fixture.url;
  process.env['MOSQUITTO_ACL_PATH'] = join(directory, 'acl');
  process.env['OWNER_COOKIE_SECRET'] = 'z'.repeat(32);
  writeFileSync(process.env['MOSQUITTO_ACL_PATH'], '');
  const store = await import('./enrollmentStore.js');
  const auth = await import('./ownerAuth.js');
  fixture.addCleanup(() => auth.closeOwnerAuthDb());
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  const key = publicKey.export({format: 'der', type: 'spki'}).subarray(-32).toString('hex').toUpperCase();
  const issue = async () => {
    const r = await store.startEnrollment('https://ukmesh.test', key, null);
    assert.ok(r);
    const signature = sign(null, Buffer.from('UKMesh MQTT enrollment v1:' + r.digest), privateKey).toString('hex');
    return { ...r, signature };
  };
  const a = await issue();
  const b = await issue();
  assert.equal(await store.confirmEnrollment(a.session, b.signature, null), false);
  await client.query("UPDATE core.mqtt_enrollments SET expires_at=now()-interval '1 second' WHERE id=$1", [a.id]);
  assert.equal(await store.confirmEnrollment(a.session, a.signature, null), false);
  const c = await issue();
  const claims = await Promise.all([b,c].map(r => store.confirmEnrollment(r.session,r.signature,null)));
  assert.deepEqual(claims.sort(), [false,true]);
  assert.equal((await client.query('SELECT 1 FROM core.owner_accounts')).rowCount, 0);
});
