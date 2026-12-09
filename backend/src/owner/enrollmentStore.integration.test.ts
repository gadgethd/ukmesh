import assert from 'node:assert/strict';
import { generateKeyPairSync, sign } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createServer } from 'node:http';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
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
  const issue = async (node = key, signer = privateKey) => {
    const r = await store.startEnrollment('https://ukmesh.test', node, null, 'fixture-station');
    assert.ok(r);
    const signature = sign(null, Buffer.from('UKMesh MQTT enrollment v1:' + r.digest), signer).toString('hex');
    return { ...r, signature };
  };
  const a = await issue();
  const b = await issue();
  assert.equal(await store.confirmEnrollment(a.session, b.signature, null), false);
  await client.query("UPDATE core.mqtt_enrollments SET expires_at=now()-interval '1 second' WHERE id=$1", [a.id]);
  assert.equal(await store.confirmEnrollment(a.session, a.signature, null), false);
  const saved = process.env['OWNER_ACL_PUBLIC_FEED_READ_USERS'];
  process.env['OWNER_ACL_PUBLIC_FEED_READ_USERS'] = 'fixture-station';
  try { await assert.rejects(store.confirmEnrollment(b.session, b.signature, null), store.InvalidEnrollmentUsername); }
  finally {
    if (saved === undefined) delete process.env['OWNER_ACL_PUBLIC_FEED_READ_USERS'];
    else process.env['OWNER_ACL_PUBLIC_FEED_READ_USERS'] = saved;
  }
  const c = await issue();
  const claims = await Promise.allSettled([b,c].map(r => store.confirmEnrollment(r.session,r.signature,null)));
  assert.equal(claims.filter(r => r.status === 'fulfilled' && r.value).length, 1);
  assert.equal(claims.filter(r => r.status === 'rejected' && r.reason instanceof store.InvalidEnrollmentUsername).length, 1);
  const other = generateKeyPairSync('ed25519');
  const otherKey = other.publicKey.export({format:'der',type:'spki'}).subarray(-32).toString('hex').toUpperCase();
  const competing = await issue(otherKey, other.privateKey);
  await assert.rejects(store.confirmEnrollment(competing.session, competing.signature, null), store.InvalidEnrollmentUsername);
  assert.equal((await client.query('SELECT 1 FROM core.owner_accounts')).rowCount, 0);
  // A lost reload acknowledgment rolls the grant back. Retrying sends the
  // same broker hash, then publishes exactly one verified grant and audit row.
  const installs: string[] = [];
  const helper = createServer(async (req, res) => {
    let payload = '';
    for await (const chunk of req) payload += chunk;
    if (req.url === '/username-available') {
      res.writeHead(JSON.parse(payload).username === 'manual-user' ? 409 : 204).end();
      return;
    }
    installs.push(payload);
    res.writeHead([503, 200][installs.length - 1] ?? 204).end();
  }).listen(0, '127.0.0.1');
  await once(helper, 'listening');
  t.after(() => { helper.closeAllConnections(); helper.close(); });
  process.env['OWNER_ACL_RELOAD_URL'] = 'http://127.0.0.1:' + (helper.address() as AddressInfo).port + '/reload';
  process.env['OWNER_ACL_RELOAD_TOKEN'] = 'q'.repeat(32);
  await store.checkUsername('unused');
  await assert.rejects(store.checkUsername('manual-user'), store.InvalidEnrollmentUsername);
  await assert.rejects(store.checkUsername('fixture-station'), store.InvalidEnrollmentUsername);
  await assert.rejects(store.installQueuedCredential(), /worker unavailable/);
  assert.equal((await client.query('SELECT 1 FROM core.owner_account_nodes')).rowCount, 0);
  // The worker applied the credential just before it lost the response. Time
  // closes the browser claim, but the broker-side change still needs a grant.
  const queued = (await client.query("UPDATE core.mqtt_enrollments SET expires_at=now()-interval '1 second' WHERE state='queued' RETURNING id")).rows[0];
  const proved = [b, c].find(request => request.id === queued.id)!;
  await issue(); // starting another browser request also cleans expired rows
  assert.deepEqual((await client.query('SELECT delivery_salt FROM core.mqtt_enrollments WHERE id=$1', [proved.id])).rows, [{ delivery_salt: null }]);
  assert.equal(await store.getEnrollment(proved.session), undefined);
  assert.equal(await store.deliverEnrollment(proved.id), false);
  await assert.rejects(store.checkUsername('fixture-station'), store.InvalidEnrollmentUsername);
  // An unrelated successful HTTP response cannot acknowledge a broker reload.
  await assert.rejects(store.installQueuedCredential(), /worker unavailable/);
  assert.equal(await store.installQueuedCredential(), true);
  assert.equal(await store.deliverEnrollment(proved.id), false);
  assert.equal(await store.installQueuedCredential(), undefined);
  assert.equal(installs.length, 3);
  assert.equal(new Set(installs).size, 1);
  assert.deepEqual((await client.query('SELECT source FROM core.owner_grant_audit')).rows, [{source:'device-signature'}]);
  const grant = (await client.query('SELECT mqtt_username FROM core.owner_account_nodes')).rows[0];
  assert.deepEqual(await auth.getOwnerNodeIdsForUsername(grant.mqtt_username), [key]);
  const additional = await store.startEnrollment('https://ukmesh.test', otherKey, grant.mqtt_username);
  assert.ok(additional);
  const additionalProof = sign(null, Buffer.from('UKMesh MQTT enrollment v1:' + additional.digest), other.privateKey).toString('hex');
  assert.equal(await store.confirmEnrollment(additional.session, additionalProof, null), false);
  assert.equal(await store.confirmEnrollment(additional.session, additionalProof, 'different-account'), false);
  assert.equal(await store.confirmEnrollment(additional.session, additionalProof, grant.mqtt_username), true);
  const linked = await store.getEnrollment(additional.session);
  assert.equal(linked?.state, 'installed');
  assert.equal(linked?.delivery_salt, null);
  assert.deepEqual((await auth.getOwnerNodeIdsForUsername(grant.mqtt_username)).sort(), [key, otherKey].sort());
  assert.equal(await store.installQueuedCredential(), undefined);
  assert.equal(installs.length, 3);
  const occupied = await issue();
  await assert.rejects(store.confirmEnrollment(occupied.session, occupied.signature, null), store.InvalidEnrollmentUsername);
  await client.query('UPDATE core.owner_account_nodes SET revoked_at=now()');
  await assert.rejects(store.confirmEnrollment(occupied.session, occupied.signature, null), store.InvalidEnrollmentUsername);
  assert.deepEqual(await auth.getOwnerNodeIdsForUsername(grant.mqtt_username), []);

});
