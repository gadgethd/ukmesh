import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import test from 'node:test';
import express from 'express';
import { registerDeviceEnrollment } from '../api/routes/deviceEnrollment.js';
import type { OwnerSession } from '../owner/ownerSession.js';
import { fixture, identity, skip } from '../../test/deviceFixture.js';
import { origin } from './config.js';
import { newPortalPassword, verifyOwnerLogin } from './password.js';

test('signed enrolment, private owner sessions and legacy publishing', { skip }, async t => {
  const { sql, auth, claims, config, brokerRequests } = await fixture(t);
  const app = express();
  app.use(express.json());
  const router = express.Router();
  let owner: OwnerSession | null = null;
  registerDeviceEnrollment(router, {
    getOwnerSession: () => owner, requireOwnerSession: () => auth.getOwnerNodeIdsForUsername(owner!.mqttUsername),
    isSecureRequest: () => true, invalidateOwnerNodeIdCache() {}, clearOwnerCache() {},
  });
  app.use('/api', router);
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.close(); });
  const base = 'http://127.0.0.1:' + (server.address() as {port: number}).port + '/api/';
  async function post(path: string, body: object, cookie = '', from: string = origin, csrf = 'csrf') {
    const response = await fetch(base + 'device-enrollment/' + path, { method: 'POST', headers: {
      'content-type': 'application/json', origin: from, 'x-csrf-token': csrf, cookie: 'meshcore_owner_csrf=csrf; ' + cookie,
    }, body: JSON.stringify(body) });
    assert.match(response.headers.get('cache-control')!, /no-store/);
    const data = response.headers.get('content-type')?.startsWith('application/json') ? await response.json() as any : {};
    return { code: response.status, data, cookie: response.headers.get('set-cookie') ?? '' };
  }

  const device = identity();
  const input = { operation: 'register' as const, iata: 'LHR', publicKey: device.key, handle: 'example', expectedOwner: null };
  await t.test('origin, CSRF, region, account and broker inventory are enforced', async () => {
    assert.equal((await post('start', input, '', 'https://other.example')).code, 403);
    assert.equal((await post('start', input, '', origin, 'wrong')).code, 403);
    assert.equal((await post('start', { ...input, iata: 'ZZZ' })).code, 400);
    assert.equal((await post('start', { ...input, trusted: true })).code, 400);
    assert.equal((await fetch(base+'device-enrollment/options',{headers:{origin:'https://wrong.example'}})).status,403);
    assert.equal((await post('start', { ...input, expectedOwner: 'another' })).code, 401);
    for (const handle of ['backend','occupied','bad/name','A']) assert.equal((await post('start', { ...input, handle })).code, 422);
  });
  await t.test('availability is read-only and checks reserved and broker names', async () => {
    const check = {handle:input.handle};
    assert.equal((await post('availability',check,'',origin,'wrong')).code,403);
    for (const handle of ['occupied','backend','Bad name','']) {
      assert.equal((await post('availability',{handle})).code,422);
    }
    const free = await post('availability',check);
    assert.equal(free.code,200);
    assert.deepEqual(free.data,{available:true});
    assert.equal(free.cookie,'');
    assert.equal((await sql.query('SELECT 1 FROM core.device_claims')).rowCount,0);
  });
  const start = await post('start', input);
  assert.equal(start.code, 200);
  assert.equal((await post('availability',{handle:input.handle})).code,422);
  assert.match(start.cookie, /HttpOnly; Secure; SameSite=Strict/);
  const cookie = start.cookie.split(';')[0]!;
  const { id, digest } = start.data;
  const proof = { id, signature: device.prove(digest) };
  await t.test('reservation, wrong key, wrong session, expiry, and single atomic consumption', async () => {
    assert.equal((await post('start', input)).code, 422);
    for (const name of ['example','obs.example']) {
      await assert.rejects(auth.provisionConfirmedOwnerGrants({ username:name,mode:'create' }), /OWNER_ACCOUNT_RESERVED/);
    }
    assert.equal((await post('prove', proof)).code, 410);
    assert.equal((await post('prove', { id, signature: identity().prove(digest) }, cookie)).code, 409);
    const expired = await post('start', { ...input, handle: 'expired' });
    await sql.query("UPDATE core.device_claims SET expires_at=now()-interval '1 second' WHERE id=$1", [expired.data.id]);
    assert.equal((await post('prove', { id: expired.data.id, signature: device.prove(expired.data.digest) }, expired.cookie)).code, 410);
    const codes = await Promise.all([1,2].map(async () => (await post('prove', proof, cookie)).code));
    assert.deepEqual(codes.sort(), [200,409]);
    assert.equal((await post('prove', proof, cookie)).code, 409);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('example'), [device.key]);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('example', 'password'), []);
  });
  await t.test('concurrent deliveries issue exactly one fixed password, with no broker fallback or premature activation', async () => {
    const activation = { id, confirm: true, saved: true, publicKey: device.key };
    assert.equal((await post('activate', activation, cookie)).code, 409);
    const options = async (session='') => await (await fetch(base+'device-enrollment/options',
      {headers:{cookie:session}})).json() as any;
    assert.equal((await options()).pending,undefined);
    const pending=(await options(cookie)).pending;
    assert.equal(pending.id,id);
    assert.equal(pending.password,undefined);
    assert.equal(pending.digest,undefined);
    assert.equal((await post('start',{...input,handle:'another'},cookie)).code,409);
    assert.equal((await post('credentials', { id, password:'user-supplied' }, cookie)).code,400);
    // Simulate a double submission on two connections with the same valid
    // browser binding. Exactly one transaction may return the secret.
    const deliveries = await Promise.all([
      post('credentials', { id }, cookie),
      post('credentials', { id }, cookie),
    ]);
    assert.deepEqual(deliveries.map(response => response.code).sort(), [200,410]);
    const result = deliveries.find(response => response.code === 200)!;
    assert.equal('password' in deliveries.find(response => response.code === 410)!.data, false);
    assert.equal((await options(cookie)).pending,undefined);
    assert.match(result.data.password, /^[a-zA-Z0-9_-]{24}$/);
    assert.equal((await post('credentials', { id }, cookie)).code, 410);
    const legacy = async () => { throw new Error('portal credential reached broker'); };
    assert.equal(await verifyOwnerLogin('example', result.data.password, legacy), true);
    assert.equal(await verifyOwnerLogin('example', 'wrong', legacy), false);
    const verifier = (await sql.query('SELECT portal_verifier FROM core.owner_accounts')).rows[0].portal_verifier;
    assert.match(verifier, /^\$argon2id\$/);
    assert.equal(verifier.includes(result.data.password), false);
    const otherCredential = await newPortalPassword();
    await assert.rejects(sql.query("UPDATE core.owner_accounts SET portal_verifier=$1 WHERE mqtt_username='example'",
      [otherCredential.verifier]), /IMMUTABLE_OWNER_LOGIN/);
    await assert.rejects(sql.query("UPDATE core.owner_accounts SET portal_verifier=NULL WHERE mqtt_username='example'"),/IMMUTABLE_OWNER_LOGIN/);
    await assert.rejects(sql.query("UPDATE core.owner_accounts SET login_method='mqtt' WHERE mqtt_username='example'"),/IMMUTABLE_OWNER_LOGIN/);
    await assert.rejects(auth.provisionConfirmedOwnerGrants({ username:'example',mode:'watch' }), /OWNER_ACCOUNT_RESERVED/);
    assert.equal((await post('reset', { id }, cookie)).code,404);
    assert.equal(await verifyOwnerLogin('example', otherCredential.password, legacy), false);
    assert.equal(await verifyOwnerLogin('example', result.data.password, legacy), true);
    assert.equal((await post('activate', { ...activation, saved: false }, cookie)).code, 400);
    assert.equal((await post('activate', { ...activation, publicKey: identity().key }, cookie)).code, 409);
    assert.equal((await post('activate', activation, cookie)).code, 200);
    assert.equal((await post('activate', activation, cookie)).code, 200);
    const status = await (await fetch(base + 'device-enrollment/status', { headers: { cookie, 'x-registration-id': id } })).json() as any;
    assert.equal(status.configured, true);
    assert.equal(status.received, false);
    assert.equal(status.password, undefined);
    assert.equal(status.connected, false);
  });
  await t.test('signed signup and activation only query broker username availability', () => {
    assert.ok(brokerRequests.length > 0);
    assert.deepEqual([...new Set(brokerRequests)], ['/username-available']);
  });
  await t.test('mixed fleet, pending account access, proof-only and different-owner conflicts', async () => {
    const other = identity();
    await sql.query("INSERT INTO core.owner_accounts(mqtt_username) VALUES ('legacy')");
    await sql.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verified_at,verification_method)
      VALUES ('legacy',$1,now(),'operator-database')`, [other.key]);
    assert.equal(await verifyOwnerLogin('legacy', 'old', async (name, pass) => name === 'legacy' && pass === 'old'), true);
    owner = { v: 4, mqttUsername: 'legacy', sid: randomUUID(), gen: 0, exp: Date.now()+60000 };
    const attempt = await claims.startClaim({ ...input, handle: undefined }, owner, config);
    await assert.rejects(claims.proveClaim({ ...attempt, owner }, device.prove(attempt.digest), config), /ownership_conflict/);
    assert.equal((await fetch(base + 'owner/observers/' + device.key + '/verification')).status, 404);
    assert.equal((await sql.query("SELECT 1 FROM core.device_incidents WHERE node_id=$1 AND category='ownership_conflict' AND NOT serious",[device.key])).rowCount,1);
    await assert.rejects(sql.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verified_at,verification_method)
      VALUES ('example',$1,now(),'operator-config')`,[identity().key]),/DEVICE_GRANT_METHOD/);
    const snapshot=await auth.getOwnerAuthorizationSnapshot('password');
    const {buildOwnerAclGrants}=await import('../owner/ownerAclGrants.js');
    assert.ok(!buildOwnerAclGrants(snapshot,new Set(['example']),['example'],['example']).some(g=>g.mqttUsername==='example'));
    const linked = identity();
    const start = await claims.startClaim({ ...input, operation: 'link', publicKey: linked.key, handle: undefined }, owner, config);
    await assert.rejects(claims.proveClaim({ ...start, owner: { ...owner, sid: randomUUID() } }, linked.prove(start.digest), config), /expired/);
    const binding = { ...start, owner };
    assert.equal((await claims.proveClaim(binding, linked.prove(start.digest), config)).credentials, false);
    await assert.rejects(claims.activateClaim(binding, linked.key, config), /ownership_conflict/);
    await assert.rejects(claims.deliverCredentials(binding), /delivery_unavailable/);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('legacy', 'password'), [other.key]);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('legacy'), [other.key, linked.key].sort());
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('legacy', 'public'), [other.key]);
    const visible = await auth.getOwnerAuthorizationSnapshot('public');
    assert.deepEqual(visible.flatMap(row => row.nodeIds), [other.key]);
    const snap = await auth.getOwnerAuthorizationSnapshot('password');
    assert.deepEqual(snap.flatMap(row => row.nodeIds), [other.key]);
    const verification = await (await fetch(base + 'owner/observers/' + linked.key + '/verification')).json() as any;
    assert.equal(verification.state, 'registered');
    assert.equal(verification.method, 'none');
    assert.equal(verification.witnesses, undefined);
    await assert.rejects(auth.upsertVerifiedOwnerGrant('legacy', device.key,
      { actor: 'fixture', verificationMethod: 'operator-config' }), /DEVICE_GRANT_RESERVED/);
  });
  await t.test('competing proof transactions cannot assign one key to multiple names', async () => {
    const radio = identity();
    const issue = () => claims.startClaim({ ...input, publicKey: radio.key, handle: undefined }, null, config);
    const starts = await Promise.all([issue(),issue()]);
    const results = await Promise.allSettled(starts.map(claim => claims.proveClaim({ ...claim, owner: null }, radio.prove(claim.digest), config)));
    assert.equal(results.filter(result => result.status === 'fulfilled').length, 1);
    assert.equal((await sql.query('SELECT FROM core.owner_account_nodes WHERE node_id=$1', [radio.key])).rowCount, 1);
  });
  await t.test('owner limits are atomic, a single audited exception is consumed only once, and the global cap still applies',async()=>{
    const {verificationAction}=await import('./operator.js');
    const own = {v:4 as const,mqttUsername:'example',sid:randomUUID(),gen:0,exp:Date.now()+60000};
    const add=async (limits: typeof config)=>{
      const next=identity();
      const pending=await claims.startClaim({ operation:'register',iata:'CWL',publicKey:next.key },own,limits);
      return claims.proveClaim({...pending,owner:own},next.prove(pending.digest),limits);
    };
    const limits={...config,devices:1,daily:1};
    await assert.rejects(add(limits),/capacity/);
    const revision=(await sql.query('SELECT revision FROM core.device_observers WHERE node_id=$1',[device.key])).rows[0].revision;
    await verificationAction(device.key,{action:'allow-extra',reason:'One extra lab radio',confirmed:true,revision},
      {actor:{id:'operator'},idempotencyKey:randomUUID()},config);
    await assert.rejects(add({...limits,global:1}),/capacity/);
    const jobs=await Promise.allSettled([add(limits),add(limits)]);
    assert.equal(jobs.filter(j=>j.status==='fulfilled').length,1);
    const [success]=jobs.filter(j=>j.status==='fulfilled');
    assert.equal(success?.value.credentials,false);
    assert.equal((await sql.query("SELECT 1 FROM core.device_audit WHERE action='allow-extra'")).rowCount,1);
    await assert.rejects(add(limits),/capacity/);
  });
});
