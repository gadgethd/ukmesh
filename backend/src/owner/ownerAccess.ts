import { verifyOwnerLogin } from '../device/password.js';
import { OWNER_CACHE_POLICIES } from './cachePolicies.js';
import mqtt from 'mqtt';
import { randomBytes } from 'node:crypto';
import { Redis } from 'ioredis';
import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import { withEnrollmentTransaction, getOwnerNodeIdsForUsername, revokeOwnerSessionsForUsername } from './ownerAuth.js';
import { query } from '../db/runtime.js';
import { getRedisConnectionOptions, getRedisUrl } from '../platform/config/redis.js';
import { reconcileOwnerAuthorization } from './ownerAclReconciler.js';
import { groupOwnerNodes, type OwnerDashboardRow } from './ownerDashboard.js';
import { createMqttCredentialVerifier } from './mqttCredentialVerifier.js';

function normalizeNodeIds(nodeIds: string[]): string[] {
  return Array.from(new Set(
    nodeIds
      .map((nodeId) => nodeId.trim().toUpperCase())
      .filter((nodeId) => /^[0-9A-F]{64}$/.test(nodeId)),
  )).sort();
}

// Time-limited DEV ownership must not outlive a database deadline in cache.
const temporaryDev = process.env['UKMESH_DEVICE_ENV']==='dev' && process.env['UKMESH_DEVICE_TEMPORARY']==='true';
const OWNER_ACCESS_CACHE_TTL_MS = Number(process.env['OWNER_ACCESS_CACHE_TTL_MS'] ?? 30_000);
const ownerNodeIdCache = new BoundedTtlMap<string, { ts: number; nodeIds: string[] }>(OWNER_CACHE_POLICIES.ownerNodeIdCache, { ttlMs: OWNER_ACCESS_CACHE_TTL_MS });
const ownerNodeIdInflight = new Map<string, Promise<string[]>>();
const OWNER_NODE_ID_INFLIGHT_MAX = 128;

// ---- seam for unit tests (default = production implementation) -----------
// The verified-grant reader is injectable so the authority rules can be proven
// without Postgres. Only this module can replace it; every production caller
// goes through the database reader.
type VerifiedOwnerGrantSource = (mqttUsername: string) => Promise<string[]>;
let verifiedOwnerGrantSource: VerifiedOwnerGrantSource = getOwnerNodeIdsForUsername;

export function __setOwnerGrantSourceForTests(source: VerifiedOwnerGrantSource | null): void {
  verifiedOwnerGrantSource = source ?? getOwnerNodeIdsForUsername;
  ownerNodeIdCache.clear();
  ownerNodeIdInflight.clear();
}

export function invalidateOwnerNodeIdCache(mqttUsername: string): void {
  ownerNodeIdCache.delete(mqttUsername.trim());
  ownerNodeIdInflight.delete(mqttUsername.trim());
}

export async function resolveOwnerNodeIds(mqttUsername: string): Promise<string[]> {
  const cacheKey = mqttUsername.trim();
  const cached = ownerNodeIdCache.get(cacheKey);
  if (!temporaryDev && cached && Date.now() - cached.ts < OWNER_ACCESS_CACHE_TTL_MS) {
    return [...cached.nodeIds];
  }
  const existing = ownerNodeIdInflight.get(cacheKey);
  if (existing) return [...await existing];
  if (ownerNodeIdInflight.size >= OWNER_NODE_ID_INFLIGHT_MAX) {
    throw new Error('OWNER_ACCESS_OVERLOADED');
  }

  const load = async (): Promise<string[]> => {
    const mode = String(process.env['OWNER_AUTHORIZATION_MODE'] ?? 'enforce').trim().toLowerCase();
    if (mode !== 'enforce' && mode !== 'shadow') {
      throw new Error(`INVALID_OWNER_AUTHORIZATION_MODE:${mode}`);
    }

    // Owner-portal authority is only ever a live, non-revoked, operator-verified
    // grant from the owner-auth database (getOwnerNodeIdsForUsername filters
    // verified_at/revoked_at/verification_method). OWNER_MQTT_USERNAME_MAP and
    // broker ACL stanzas are WRITE scope: they let a credential publish, they do
    // not establish who owns a node. The old shadow-mode fallback rebuilt
    // authority from those sources whenever the verified list was empty, which
    // turned broker write access into portal authority and survived revocation.
    // An empty verified list is therefore final in EVERY mode, shadow included.
    return normalizeNodeIds(await verifiedOwnerGrantSource(cacheKey));
  };
  const tracked = load()
    .then((nodeIds) => {
      if (!temporaryDev && ownerNodeIdInflight.get(cacheKey) === tracked) ownerNodeIdCache.set(cacheKey, { ts: Date.now(), nodeIds });
      return nodeIds;
    })
    .finally(() => {
      if (ownerNodeIdInflight.get(cacheKey) === tracked) ownerNodeIdInflight.delete(cacheKey);
    });
  ownerNodeIdInflight.set(cacheKey, tracked);
  return [...await tracked];
}

export async function autoLinkOwnerNodeIds(mqttUsername: string): Promise<string[]> {
  const portal = await withEnrollmentTransaction(async client => (await client.query(
    "SELECT 1 FROM core.owner_accounts WHERE mqtt_username=$1 AND login_method='argon2id'", [mqttUsername])).rowCount);
  if (!portal) await reconcileOwnerAuthorization();
  invalidateOwnerNodeIdCache(mqttUsername);
  return resolveOwnerNodeIds(mqttUsername);
}

const verifyBroker = createMqttCredentialVerifier(verifyMqttCredentialsViaBroker);
export const verifyMqttCredentials = (username: string, password: string) => verifyOwnerLogin(username, password, verifyBroker);

// ---- Credential generation (BUG-010) ----
// An owner session is an encrypted cookie carrying a server-side session id
// (`sid`), the credential generation that minted it (`gen`), and a seven-day
// expiry. The `owner_sessions` row is the authority: the guard rejects a cookie
// whose row is missing, revoked, or expired, and separately rejects one whose
// `gen` no longer matches Redis. Bumping the generation is an explicit operator
// action (`npm run owner-auth:revoke -- <user>`), which increments Redis and
// revokes every server-side session for that username in the same command. It
// is never inferred from a broker password rejection, and no broker credential
// is cached in this process.
const OWNER_CRED_GEN_KEY = (username: string) => `owner:credential-gen:${username}`;
const OWNER_CRED_GEN_TTL_MS = 90 * 24 * 60 * 60 * 1000;

let credGenRedis: Redis | null = null;

function getCredGenRedis(): Redis {
  if (!credGenRedis) {
    credGenRedis = new Redis(getRedisUrl(), getRedisConnectionOptions());
    credGenRedis.on('error', (e: Error) => console.error('[redis/owner-credgen] error', e.message));
  }
  return credGenRedis;
}

/** The credential generation could not be read; callers must treat every session as unverified. */
export class OwnerCredentialGenerationUnavailableError extends Error {
  constructor(options: { cause?: unknown } = {}) {
    super('OWNER_CREDENTIAL_GENERATION_UNAVAILABLE', options);
    this.name = 'OwnerCredentialGenerationUnavailableError';
  }
}

/**
 * Current credential generation for a username (0 when never minted).
 *
 * Fails CLOSED: when Redis cannot answer, this throws instead of returning 0.
 * Returning 0 would compare equal to every session minted before the first
 * rotation, silently bypassing revocation for the whole outage window.
 */
export async function getOwnerCredentialGeneration(mqttUsername: string): Promise<number> {
  let value: string | null;
  try {
    value = await getCredGenRedis().get(OWNER_CRED_GEN_KEY(mqttUsername));
  } catch (error) {
    console.error(
      '[owner-credgen] read failed; refusing to validate owner sessions',
      error instanceof Error ? error.message : error,
    );
    throw new OwnerCredentialGenerationUnavailableError({ cause: error });
  }
  if (value === null) return 0;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    console.error('[owner-credgen] unreadable generation value; refusing to validate owner sessions');
    throw new OwnerCredentialGenerationUnavailableError();
  }
  return parsed;
}

/**
 * Bump the credential generation, invalidating every session minted under an
 * older password. Errors propagate so an operator reset cannot report success
 * unless revocation was recorded.
 */
export async function bumpOwnerCredentialGeneration(mqttUsername: string): Promise<void> {
  const normalized = mqttUsername.trim();
  const redis = getCredGenRedis();
  const key = OWNER_CRED_GEN_KEY(normalized);
  await redis.incr(key);
  await redis.pexpire(key, OWNER_CRED_GEN_TTL_MS);
  await revokeOwnerSessionsForUsername(normalized);
}

export async function closeOwnerCredentialGenerationClient(): Promise<void> {
  if (!credGenRedis) return;
  const client = credGenRedis;
  credGenRedis = null;
  await client.quit();
}

function verifyMqttCredentialsViaBroker(mqttUsername: string, mqttPassword: string): Promise<boolean> {
  const brokerUrl = String(process.env['MQTT_BROKER_URL'] ?? 'ws://mosquitto:9001');
  const clientId = `owner-auth-${randomBytes(6).toString('hex')}`;
  const client = mqtt.connect(brokerUrl, {
    username: mqttUsername,
    password: mqttPassword,
    reconnectPeriod: 0,
    connectTimeout: 5_000,
    clean: true,
    clientId,
  });

  return new Promise((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      client.removeAllListeners();
      client.end(true);
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), 6_000);
    client.once('connect', () => finish(true));
    client.once('error', () => finish(false));
    client.once('close', () => finish(false));
  });
}

export async function buildOwnerDashboard(nodeIds: string[]) {
  const ownedNodes = await query<OwnerDashboardRow>(
    `SELECT n.node_id AS canonical_id,
            n.name,
            n.network,
            n.last_seen::text,
            n.advert_count,
            n.lat,
            n.lon,
            n.iata,
            n.role,
            n.identity_source_ids AS members
       FROM core.node_identity_nodes n
      WHERE n.node_id IN (
        SELECT meshcore_canonical_node_id(source_node_id)
          FROM unnest($1::text[]) AS source(source_node_id)
      )
      ORDER BY n.last_seen DESC NULLS LAST`,
    [nodeIds],
  );

  return { nodes: groupOwnerNodes(ownedNodes.rows, nodeIds) };
}
