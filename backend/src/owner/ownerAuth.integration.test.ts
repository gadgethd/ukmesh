import assert from 'node:assert/strict';
import test from 'node:test';
import { generateKeyPairSync, randomBytes, randomUUID, sign } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import pg from 'pg';
import express, { type Request, type Response } from 'express';
import { rateLimit } from 'express-rate-limit';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.js';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { createOwnerSessionGuard } from '../api/ownerSessionGuard.js';
import { decryptOwnerSession, encryptOwnerSession, getOwnerSession, isSecureRequest } from './ownerSession.js';

const ownerEndpoint = String(process.env['TEST_OWNER_DATABASE_URL'] ?? '').trim();
let testOwnerDatabaseUrl: string;
const testRedisUrl = String(process.env['TEST_REDIS_URL'] ?? '').trim();

function isLoopbackRedisUrl(raw: string): boolean {
  try {
    const parsed = new URL(raw);
    return ['127.0.0.1', 'localhost', '[::1]', '::1'].includes(parsed.hostname);
  } catch {
    return false;
  }
}

const isolatedRedisUrl = isLoopbackRedisUrl(testRedisUrl) ? testRedisUrl : '';

function adminUrlFor(ownerUrl: string): string {
  const url = new URL(ownerUrl);
  url.pathname = '/postgres';
  return url.toString();
}

// Test setup queries use the consolidated fixture's post-migration path.
// The application establishes its own session-table path on its owner pool.
function withOwnerSearchPath(url: string): string {
  const parsed = new URL(url);
  parsed.searchParams.set('options', '-c search_path=mesh,core,analytics,ops,public');
  return parsed.toString();
}

test.before(async t => {
  if (!ownerEndpoint) return;
  // The fixture includes simulated ACL state. Create a fresh loopback database
  // even if the named test database already exists.
  assert.ok('after' in t);
  const fixture = await createDisposableDatabase(t, adminUrlFor(ownerEndpoint), 'owner_auth');
  testOwnerDatabaseUrl = fixture.url;
  fixture.addCleanup(async () => {
    if (ownerAuthPromise) await (await ownerAuthPromise).closeOwnerAuthDb();
  });
  fixture.addCleanup(async () => {
    if (!ownerAccessPromise) return;
    await (await ownerAccessPromise).closeOwnerCredentialGenerationClient();
    await (await import('../db/runtime.js')).closeDb();
  });

  // Owner auth, dashboard and live routes use separate pools. Pin every role
  // before importing any of them so none can pick up a deployment URL.
  process.env['OWNER_DATABASE_URL'] = testOwnerDatabaseUrl;
  process.env['DATABASE_URL'] = testOwnerDatabaseUrl;
  process.env['MESHCORE_HTTP_DATABASE_URL'] = testOwnerDatabaseUrl;
  process.env['MESHCORE_INGEST_DATABASE_URL'] = testOwnerDatabaseUrl;
  process.env['MESHCORE_WORKER_DATABASE_URL'] = testOwnerDatabaseUrl;
  process.env['OWNER_SESSION_MAX_PER_USER'] = '2';
  // Credential-generation tests must only touch an isolated loopback Redis;
  // never inherit a deployment REDIS_URL that could revoke real sessions.
  if (isolatedRedisUrl) process.env['REDIS_URL'] = isolatedRedisUrl;
  process.env['OWNER_COOKIE_SECRET'] = randomBytes(32).toString('hex');
  const pool = new pg.Pool({ connectionString: testOwnerDatabaseUrl, options: POST_MOVE_SEARCH_PATH });
  try {
    await bootstrapBaseSchemaFixture(pool);
  } finally {
    await pool.end();
  }
});

const skip = ownerEndpoint ? false : 'TEST_OWNER_DATABASE_URL required';
const rotationSkip = skip || (isolatedRedisUrl ? false : 'TEST_REDIS_URL must point to a loopback fixture');

type OwnerAuthModule = typeof import('./ownerAuth.js');
let ownerAuthPromise: Promise<OwnerAuthModule> | undefined;
let schemaInitialized = false;
let ownerAccessPromise: Promise<typeof import('../owner/ownerAccess.js')> | undefined;

async function ownerAccess(): Promise<typeof import('../owner/ownerAccess.js')> {
  ownerAccessPromise ??= import('../owner/ownerAccess.js');
  return ownerAccessPromise;
}


async function ownerAuth(): Promise<OwnerAuthModule> {
  ownerAuthPromise ??= import('./ownerAuth.js');
  const module = await ownerAuthPromise;
  if (!schemaInitialized) {
    await module.initOwnerAuthDb();
    await module.initOwnerAuthDb();
    schemaInitialized = true;
  }
  return module;
}

async function withTestClient<T>(run: (client: pg.Client) => Promise<T>): Promise<T> {
  const client = new pg.Client({ connectionString: withOwnerSearchPath(testOwnerDatabaseUrl) });
  await client.connect();
  try {
    return await run(client);
  } finally {
    await client.end().catch(() => undefined);
  }
}

function uniqueName(prefix: string): string {
  return `${prefix}-${randomUUID()}`;
}

function nodeId(): string {
  return randomBytes(32).toString('hex').toUpperCase();
}

async function waitForAdvisoryLockWait(timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await withTestClient((client) => client.query<{ waiting: boolean }>(
      `SELECT EXISTS (
         SELECT 1
           FROM pg_stat_activity
          WHERE datname = current_database()
            AND state = 'active'
            AND wait_event_type = 'Lock'
            AND query LIKE '%pg_advisory_xact_lock%'
       ) AS waiting`,
    ));
    if (result.rows[0]?.waiting === true) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error('owner session creation never blocked on the per-user advisory lock');
}

test('owner schema DDL is idempotent', { skip }, async () => {
  const { initOwnerAuthDb } = await ownerAuth();
  await initOwnerAuthDb();
});

test('confirmed provisioning records exact audited grants once and preserves configured grants and tombstones', { skip }, async () => {
  const { provisionConfirmedOwnerGrants, getOwnerNodeIdsForUsername, revokeOwnerGrant, upsertVerifiedOwnerGrant } = await ownerAuth();
  const username = uniqueName('operator-provision');
  const [first, configured, revoked, unapproved] = [nodeId(), nodeId(), nodeId(), nodeId()];
  const approval = { nodeIds: [first], actor: 'newuser:fixture', configuredKeys: [] };
  assert.deepEqual(await provisionConfirmedOwnerGrants({ username, mode: 'create', approval }), [first]);
  assert.deepEqual(await provisionConfirmedOwnerGrants({ username, mode: 'watch', approval }), [first]);
  await assert.rejects(provisionConfirmedOwnerGrants({ username, mode: 'watch', approval: {
    ...approval, nodeIds: [first, unapproved],
  } }), /OWNER_ACCOUNT_ALREADY_LINKED/);

  await upsertVerifiedOwnerGrant(username, configured, {
    verificationMethod: 'operator-config', actor: 'config-reconciler',
  });
  await provisionConfirmedOwnerGrants({ username, mode: 'link', approval: {
    ...approval, nodeIds: [configured, revoked], configuredKeys: [configured],
  } });
  await revokeOwnerGrant(username, revoked, { actor: 'integration-test', reason: 'operator revoked' });
  await assert.rejects(provisionConfirmedOwnerGrants({ username, mode: 'link', approval: {
    ...approval, nodeIds: [unapproved, revoked],
  } }), /OWNER_GRANT_REVIEW_REQUIRED/);
  assert.deepEqual(await getOwnerNodeIdsForUsername(username), [first, configured].sort());

  const audit = await withTestClient((client) => client.query(
    `SELECT node_id, event_type, source, actor FROM core.owner_grant_audit
      WHERE mqtt_username = $1 ORDER BY occurred_at`, [username],
  ));
  assert.deepEqual(audit.rows, [
    { node_id: first, event_type: 'grant', source: 'operator-database', actor: approval.actor },
    { node_id: configured, event_type: 'grant', source: 'operator-config', actor: 'config-reconciler' },
    { node_id: revoked, event_type: 'grant', source: 'operator-database', actor: approval.actor },
    { node_id: revoked, event_type: 'revoke', source: 'operator-database', actor: 'integration-test' },
  ]);
  await withTestClient((client) => client.query(
    'UPDATE core.owner_accounts SET is_active = FALSE WHERE mqtt_username = $1', [username],
  ));
  await assert.rejects(provisionConfirmedOwnerGrants({ username, mode: 'link', approval }), /OWNER_ACCOUNT_INACTIVE/);
  assert.deepEqual(await getOwnerNodeIdsForUsername(username), []);
});

test('concurrent first owner approvals cannot combine different confirmed key sets', { skip }, async () => {
  const { ensureOwnerAccount, getOwnerNodeIdsForUsername, provisionConfirmedOwnerGrants } = await ownerAuth();
  const username = uniqueName('concurrent-provision');
  await ensureOwnerAccount(username);
  const approved = await Promise.allSettled([nodeId(), nodeId()].map((key) => provisionConfirmedOwnerGrants({
    username, mode: 'watch', approval: { nodeIds: [key], configuredKeys: [], actor: 'newuser:fixture' },
  })));
  const accepted = approved.filter((result) => result.status === 'fulfilled');
  const rejected = approved.filter((result) => result.status === 'rejected');
  assert.equal(accepted.length, 1);
  assert.equal(rejected.length, 1);
  assert.match(String(rejected[0]?.reason), /OWNER_ACCOUNT_ALREADY_LINKED/);
  assert.deepEqual(await getOwnerNodeIdsForUsername(username), accepted[0]?.value);
});

test('owner sessions persist, revoke, reject mismatched users, and expire', { skip }, async () => {
  const {
    createOwnerSession,
    isOwnerSessionActive,
    revokeOwnerSession,
  } = await ownerAuth();
  const user = uniqueName('integration-core');

  const first = await createOwnerSession(user, 60_000);
  assert.match(first.sessionId, /^[0-9a-f-]{36}$/i);
  assert.equal(await isOwnerSessionActive(first.sessionId, user), true);
  assert.equal(await isOwnerSessionActive(first.sessionId, `${user}-other`), false);

  await revokeOwnerSession(first.sessionId);
  assert.equal(await isOwnerSessionActive(first.sessionId, user), false);

  const expiring = await createOwnerSession(user, 1);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(await isOwnerSessionActive(expiring.sessionId, user), false);
});

test('credential rotation revokes the server session and invalidates the old cookie', { skip: rotationSkip }, async () => {
  const {
    createOwnerSession,
    isOwnerSessionActive,
  } = await ownerAuth();
  const {
    bumpOwnerCredentialGeneration,
    getOwnerCredentialGeneration,
  } = await ownerAccess();
  const user = uniqueName('integration-rotation');
  const cookieName = 'meshcore_owner_session';
  const grantedNode = nodeId();

  const generationBefore = await getOwnerCredentialGeneration(user);
  const oldSession = await createOwnerSession(user, 60_000);
  const oldCookie = encryptOwnerSession({
    v: 4,
    mqttUsername: user,
    sid: oldSession.sessionId,
    exp: oldSession.expiresAt,
    gen: generationBefore,
  });

  await bumpOwnerCredentialGeneration(user);

  assert.equal(await isOwnerSessionActive(oldSession.sessionId, user), false);
  assert.equal(await getOwnerCredentialGeneration(user), generationBefore + 1);

  function recorder() {
    const state: { statusCode: number; body: unknown; cleared: string[] } = {
      statusCode: 200,
      body: undefined,
      cleared: [],
    };
    const response = {
      clearCookie(name: string) { state.cleared.push(name); return response; },
      status(code: number) { state.statusCode = code; return response; },
      json(body: unknown) { state.body = body; return response; },
    } as unknown as Response;
    return { response, state };
  }

  const guard = createOwnerSessionGuard({
    ownerCookieName: cookieName,
    getOwnerSession: (req) => getOwnerSession(req, cookieName),
    getOwnerCredentialGeneration,
    isOwnerSessionActive,
    touchOwnerSession: async () => undefined,
    resolveOwnerNodeIds: async () => [grantedNode],
  });

  const oldRequest = { headers: { cookie: `${cookieName}=${oldCookie}` } } as unknown as Request;
  const oldResponse = recorder();
  assert.equal(await guard(oldRequest, oldResponse.response), null);
  assert.equal(oldResponse.state.statusCode, 401);
  assert.deepEqual(oldResponse.state.body, { error: 'Credentials have been rotated — please log in again' });

  // A fresh login reads the bumped generation before minting its server row,
  // which is what makes the new cookie valid while the old one stays dead.
  const freshGeneration = await getOwnerCredentialGeneration(user);
  const freshSession = await createOwnerSession(user, 60_000);
  const freshCookie = encryptOwnerSession({
    v: 4,
    mqttUsername: user,
    sid: freshSession.sessionId,
    exp: freshSession.expiresAt,
    gen: freshGeneration,
  });
  assert.equal(decryptOwnerSession(freshCookie)?.gen, generationBefore + 1);
  assert.equal(await isOwnerSessionActive(freshSession.sessionId, user), true);

  const freshRequest = { headers: { cookie: `${cookieName}=${freshCookie}` } } as unknown as Request;
  const freshResponse = recorder();
  const nodeIds = await guard(freshRequest, freshResponse.response);
  assert.deepEqual(nodeIds, [grantedNode]);
  assert.equal(freshResponse.state.statusCode, 200);
});

test('owner session cap revokes the oldest session and keeps the newest', { skip }, async () => {
  const { createOwnerSession, isOwnerSessionActive } = await ownerAuth();
  const user = uniqueName('integration-cap');

  const first = await createOwnerSession(user, 60_000);
  const second = await createOwnerSession(user, 60_000);
  const third = await createOwnerSession(user, 60_000);

  assert.equal(await isOwnerSessionActive(first.sessionId, user), false);
  assert.equal(await isOwnerSessionActive(second.sessionId, user), true);
  assert.equal(await isOwnerSessionActive(third.sessionId, user), true);
});

test('a login delayed on the per-user lock cannot be pruned by its own creation', { skip }, async () => {
  const { createOwnerSession, isOwnerSessionActive } = await ownerAuth();
  const user = uniqueName('integration-lock');
  const oldest = await createOwnerSession(user, 60_000);

  const holder = new pg.Client({ connectionString: withOwnerSearchPath(testOwnerDatabaseUrl) });
  await holder.connect();
  try {
    await holder.query('SELECT pg_advisory_lock(hashtext($1))', [`owner-session:${user}`]);
    const pending = createOwnerSession(user, 60_000);
    await waitForAdvisoryLockWait();

    // These two logins win the cap while the delayed transaction is blocked.
    // The delayed transaction's NOW() (transaction start) predates both.
    const whileWaitingA = randomUUID();
    const whileWaitingB = randomUUID();
    const expiresAt = Date.now() + 60_000;
    await holder.query(
      `INSERT INTO owner_sessions (session_id, mqtt_username, expires_at)
       VALUES ($1, $2, to_timestamp($3 / 1000.0))`,
      [whileWaitingA, user, expiresAt],
    );
    await holder.query('SELECT pg_sleep(0.01)');
    await holder.query(
      `INSERT INTO owner_sessions (session_id, mqtt_username, expires_at)
       VALUES ($1, $2, to_timestamp($3 / 1000.0))`,
      [whileWaitingB, user, expiresAt],
    );
    await holder.query('SELECT pg_advisory_unlock(hashtext($1))', [`owner-session:${user}`]);

    const delayed = await pending;

    // The delayed session was inserted after whileWaitingB, so a later login
    // must rank it above whileWaitingB rather than trusting its transaction start.
    const newest = await createOwnerSession(user, 60_000);
    assert.equal(await isOwnerSessionActive(newest.sessionId, user), true);
    assert.equal(await isOwnerSessionActive(delayed.sessionId, user), true);
    assert.equal(await isOwnerSessionActive(whileWaitingB, user), false);

    assert.equal(await isOwnerSessionActive(whileWaitingA, user), false);
    assert.equal(await isOwnerSessionActive(oldest.sessionId, user), false);
  } finally {
    await holder.end().catch(() => undefined);
  }
});

test('revoking the last effective grant revokes sessions despite a legacy unverified row', { skip }, async () => {
  const {
    createOwnerSession,
    getOwnerNodeIdsForUsername,
    isOwnerSessionActive,
    revokeOwnerGrant,
    upsertVerifiedOwnerGrant,
  } = await ownerAuth();
  const user = uniqueName('integration-unverified');
  const grantedNode = nodeId();

  await upsertVerifiedOwnerGrant(user, grantedNode, {
    verificationMethod: 'operator-database',
    actor: 'integration-test',
  });
  const session = await createOwnerSession(user, 60_000);
  await withTestClient((client) => client.query(
    'INSERT INTO owner_account_nodes (mqtt_username, node_id) VALUES ($1, $2)',
    [user, nodeId()],
  ));

  await revokeOwnerGrant(user, grantedNode, {
    actor: 'integration-test',
    reason: 'regression coverage',
  });

  assert.deepEqual(await getOwnerNodeIdsForUsername(user), []);
  assert.equal(await isOwnerSessionActive(session.sessionId, user), false);
});

test('a failed session revocation rolls back the grant revocation atomically', { skip }, async () => {
  const {
    createOwnerSession,
    getOwnerNodeIdsForUsername,
    isOwnerSessionActive,
    revokeOwnerGrant,
    upsertVerifiedOwnerGrant,
  } = await ownerAuth();
  const user = uniqueName('integration-atomic');
  const grantedNode = nodeId();

  await upsertVerifiedOwnerGrant(user, grantedNode, {
    verificationMethod: 'operator-database',
    actor: 'integration-test',
  });
  const session = await createOwnerSession(user, 60_000);

  try {
    await withTestClient(async (client) => {
      await client.query('DROP TRIGGER IF EXISTS owner_sessions_test_fail ON owner_sessions');
      await client.query(
        `CREATE OR REPLACE FUNCTION owner_sessions_test_fail() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
           IF OLD.mqtt_username = TG_ARGV[0] THEN
             RAISE EXCEPTION 'injected owner session revocation failure';
           END IF;
           RETURN NEW;
         END
         $$`,
      );
      await client.query(
        `CREATE TRIGGER owner_sessions_test_fail
           BEFORE UPDATE ON owner_sessions
           FOR EACH ROW EXECUTE FUNCTION owner_sessions_test_fail(${client.escapeLiteral(user)})`,
      );
    });

    await assert.rejects(
      revokeOwnerGrant(user, grantedNode, {
        actor: 'integration-test',
        reason: 'atomicity coverage',
      }),
      /injected owner session revocation failure/,
    );

    assert.deepEqual(await getOwnerNodeIdsForUsername(user), [grantedNode]);
    assert.equal(await isOwnerSessionActive(session.sessionId, user), true);
  } finally {
    await withTestClient(async (client) => {
      await client.query('DROP TRIGGER IF EXISTS owner_sessions_test_fail ON owner_sessions');
      await client.query('DROP FUNCTION IF EXISTS owner_sessions_test_fail()');
    }).catch(() => undefined);
  }
});

test('signed-in owners link another repeater without issuing credentials or transferring a grant', { skip }, async t => {
  // Use a private ACL file, real sessions, signatures and SQL. No broker or
  // hardware is involved. CI also has a disposable Redis generation store.
  const directory = mkdtempSync(join(tmpdir(), 'ukmesh-owner-link-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const aclPath = join(directory, 'acl');
  writeFileSync(aclPath, '');
  const origin = 'https://ukmesh.test';
  Object.assign(process.env, {
    MQTT_SELF_ENROLLMENT: 'true', MQTT_ENROLLMENT_ORIGIN: origin, MOSQUITTO_ACL_PATH: aclPath,
    OWNER_ACL_MODE: 'apply', OWNER_ACL_RELOAD_URL: '', OWNER_ACL_RELOAD_TOKEN: '', OWNER_MQTT_USERNAME_MAP: '',
  });
  const auth = await ownerAuth();
  const access = await ownerAccess();
  const db = await import('../db/runtime.js');
  const { registerOwnerRoutes } = await import('../api/routes/owner.js');
  const { renderOwnerAcl, OWNER_ACL_RENDERER_VERSION } = await import('../mqtt/aclManager.js');
  const alice = uniqueName('operator');
  const bob = uniqueName('operator');
  const credentials = new Map([alice, bob].map(name => [name, randomBytes(18).toString('hex')]));
  const stale = nodeId();
  const other = nodeId();
  const device = generateKeyPairSync('ed25519');
  const publicKey = device.publicKey.export({ format: 'der', type: 'spki' }).subarray(-32).toString('hex').toUpperCase();
  for (const [user, id] of [[alice, stale], [bob, other]]) {
    await auth.upsertVerifiedOwnerGrant(user, id, { verificationMethod: 'operator-database', actor: 'test' });
  }
  await db.query(`INSERT INTO core.nodes(node_id, network, name, role, last_seen) VALUES
    ($1, 'ukmesh', 'Quiet', 2, now() - interval '3 hours'),
    ($2, 'ukmesh', 'Other', 2, now()),
    ($3, 'ukmesh', 'Fresh', 2, now() - interval '2 minutes')`, [stale, other, publicKey]);

  const ownerCookieName = 'meshcore_owner_session';
  const guard = {
    ownerCookieName, getOwnerSession: (req: Request) => getOwnerSession(req, ownerCookieName),
    getOwnerCredentialGeneration: isolatedRedisUrl ? access.getOwnerCredentialGeneration : async () => 0,
    isOwnerSessionActive: auth.isOwnerSessionActive, touchOwnerSession: auth.touchOwnerSession,
    resolveOwnerNodeIds: access.resolveOwnerNodeIds,
  };
  const app = express().set('trust proxy', 'loopback');
  const router = express.Router();
  const service = registerOwnerRoutes(router, {
    ...guard, requireOwnerSession: createOwnerSessionGuard(guard),
    ownerLiveCache: new Map(), ownerLiveCacheTtlMs: 60_000, ownerDashboardCacheTtlMs: 60_000,
    ownerLastHopCacheTtlMs: 60_000, ownerSessionTtlMs: 600_000,
    mqttUsernameMaxLen: 128, mqttPasswordMaxLen: 128, ownerLoginLimiter: rateLimit({ limit: 10 }), ownerLoginUsernameLimiter: rateLimit({ limit: 10 }),
    hasControlChars: value => /[\u0000-\u001F\u007F]/.test(value),
    verifyMqttCredentials: async (name, password) => credentials.get(name) === password,
    autoLinkOwnerNodeIds: access.resolveOwnerNodeIds, buildOwnerDashboard: access.buildOwnerDashboard,
    invalidateOwnerNodeIdCache: access.invalidateOwnerNodeIdCache, encryptOwnerSession, isSecureRequest,
    createOwnerSession: auth.createOwnerSession, revokeOwnerSession: auth.revokeOwnerSession,
    revokeOwnerSessionsForUsername: auth.revokeOwnerSessionsForUsername, revokeOwnerGrant: auth.revokeOwnerGrant,
    query: db.query,
  });
  const server = app.use('/api', express.json(), router).listen(0, '127.0.0.1');
  t.after(() => {
    service.close();
    server.closeAllConnections();
    server.close();
  });
  await once(server, 'listening');
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const base = 'http://127.0.0.1:' + address.port + '/api/';
  async function request(path: string, cookie = '', body?: object, status = 200, csrf = '') {
    const response = await fetch(base + path, {
      method: body ? 'POST' : 'GET', redirect: 'error', body: body && JSON.stringify(body),
      headers: { cookie, origin, 'content-type': 'application/json', 'x-forwarded-proto': 'https', 'x-csrf-token': csrf },
    });
    assert.equal(response.status, status, path + ' returned ' + response.status);
    return response;
  }
  function readCookie(response: Awaited<ReturnType<typeof request>>, name: string) {
    const header = response.headers.getSetCookie().find(value => value.startsWith(name + '='));
    assert.ok(header, 'Missing ' + name);
    return header.split(';')[0];
  }
  async function login(mqttUsername: string) {
    const csrf = await request('owner/csrf');
    const { csrfToken } = await csrf.json() as { csrfToken: string };
    const csrfCookie = readCookie(csrf, 'meshcore_owner_csrf');
    const response = await request('owner/login', csrfCookie,
      { mqttUsername, mqttPassword: credentials.get(mqttUsername) }, 200, csrfToken);
    return { cookie: readCookie(response, ownerCookieName) + '; ' + csrfCookie, csrfToken };
  }
  async function begin(cookie: string, expectedOwner: string) {
    const response = await request('mqtt-enrollment/start', cookie, { publicKey, expectedOwner });
    const { digest } = await response.json() as { digest: string };
    const signature = sign(null, Buffer.from('UKMesh MQTT enrollment v1:' + digest), device.privateKey).toString('hex');
    return { cookie: readCookie(response, '__Host-ukmesh-enroll'), signature };
  }
  const { cookie: a, csrfToken: aliceToken } = await login(alice);
  const { cookie: b, csrfToken: bobToken } = await login(bob);
  const owner = { publicKey, expectedOwner: alice };
  const options = await request('mqtt-enrollment/options', a);
  assert.deepEqual(await options.json(), { enabled: true, existingOwner: true, ownerUsername: alice });
  await request('mqtt-enrollment/start', '', owner, 401);
  await request('mqtt-enrollment/start', b, owner, 401);
  const challenge = await begin(a, alice);
  const linked = a + '; ' + challenge.cookie;
  const switched = b + '; ' + challenge.cookie;
  const proof = { signature: challenge.signature, expectedOwner: alice };
  const prove = 'mqtt-enrollment/prove';
  const status = 'mqtt-enrollment/status';
  async function dashboardIds(session: string) {
    const response = await request('owner/session', session);
    const { dashboard } = await response.json() as { dashboard: { nodes: { node_id: string }[] } };
    return dashboard.nodes.map(node => node.node_id);
  }
  async function checkStatus(state: string, claim = false) {
    const response = await request(status, linked, { ...owner, claim });
    const expected = state === 'ready' || state === 'waiting' ? { username: alice } : {};
    assert.deepEqual(await response.json(), { publicKey, state, ...expected });
  }

  await t.test('the challenge is bound to the signed-in account and device', async () => {
    await request(prove, challenge.cookie, proof, 401);
    await request(prove, switched, proof, 401);
    await request(prove, switched, { ...proof, expectedOwner: bob }, 409);
    await request(prove, linked, { ...proof, signature: '0'.repeat(128) }, 409);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(alice), [stale]);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(bob), [other]);
  });

  await t.test('a retried proof adds just one grant and waits for the matching ACL', async () => {
    for (let attempt = 0; attempt < 2; attempt++) {
      assert.deepEqual(await (await request(prove, linked, proof)).json(), { state: 'configuring' });
    }
    const audit = await db.query(`SELECT mqtt_username, source FROM core.owner_grant_audit
      WHERE node_id=$1 AND event_type='grant'`, [publicKey]);
    assert.deepEqual(audit.rows, [{ mqtt_username: alice, source: 'device-signature' }]);
    const stored = await db.query(`SELECT additional, state, delivery_salt, password_hash
      FROM core.mqtt_enrollments WHERE node_id=$1`, [publicKey]);
    assert.deepEqual(stored.rows, [{ additional: true, state: 'installed', delivery_salt: null, password_hash: null }]);
    await request(status, a, owner, 410);
    await request(status, linked, { ...owner, publicKey: other }, 409);
    await request(status, switched, { publicKey, expectedOwner: bob }, 409);
    await request(status, switched, { publicKey, claim: true }, 403);
    await checkStatus('configuring', true);

    const acl = renderOwnerAcl('', [
      { mqttUsername: alice, nodeIds: [stale, publicKey] }, { mqttUsername: bob, nodeIds: [other] },
    ], []);
    const generation = acl.generation;
    await auth.saveOwnerAclArtifact({ ...acl, rendererVersion: OWNER_ACL_RENDERER_VERSION, mode: 'apply', applied: true });
    await auth.updateOwnerAclState({ desiredGeneration: generation, renderedGeneration: generation, appliedGeneration: generation, verified: true });
    await checkStatus('configuring');
    writeFileSync(aclPath, acl.content);
    await checkStatus('available');
    await checkStatus('ready', true);
    await checkStatus('waiting');
  });

  await t.test('already linked devices give the same conflict to either account', async () => {
    for (const [session, expectedOwner] of [[a, alice], [b, bob]]) {
      const retry = await begin(session, expectedOwner);
      const response = await request(prove, session + '; ' + retry.cookie, { expectedOwner, signature: retry.signature }, 409);
      assert.equal(await response.text(), 'Conflict');
    }
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(alice), [stale, publicKey].sort());
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(bob), [other]);
  });

  await t.test('the original session sees both fresh and stale repeaters and the other owner sees neither', async () => {
    assert.deepEqual(await dashboardIds(a), [publicKey, stale]);
    assert.deepEqual(await dashboardIds(b), [other]);
    for (const [key, level] of [[publicKey, 'info'], [stale, 'error']]) {
      const path = 'owner/live?nodeId=' + key;
      const response = await request(path, a);
      const live = await response.json() as { nodeId: string; alerts: { level: string }[] };
      assert.equal(live.nodeId, key);
      assert.equal(live.alerts[0].level, level);
      await request(path, b, undefined, 403); // The live response is already cached.
    }
  });

  await t.test('only the owner can remove the radio and a released key cannot be claimed by another account', async () => {
    const remove = 'owner/remove-repeater';
    const body = { nodeId: publicKey, confirm: true };
    await request(remove, b, body, 403, bobToken);
    await request(remove, a, body, 403); // Missing CSRF token.
    await request(remove, a, body, 200, aliceToken);
    assert.deepEqual(await dashboardIds(a), [stale]);
    await request('owner/live?nodeId=' + publicKey, a, undefined, 403);
    await request(status, linked, owner, 409);

    // Even once the old ACL and browser claim are gone, a revoked grant
    // still requires an operator to approve the transfer.
    writeFileSync(aclPath, '');
    await db.query('UPDATE core.mqtt_enrollments SET expires_at=now() WHERE node_id=$1', [publicKey]);
    const retry = await begin(b, bob);
    await request(prove, b + '; ' + retry.cookie, { expectedOwner: bob, signature: retry.signature }, 409);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(bob), [other]);
    await auth.revokeOwnerSessionsForUsername(alice);
    await request('mqtt-enrollment/options', a, undefined, 401);
    await request('owner/session', a, undefined, 401);
  });
});
