import pg from 'pg';
import { randomUUID } from 'node:crypto';
import { boundedIntegerSetting } from '../platform/config/boundedNumber.js';
import { databaseUrlForRole } from '../platform/config/database.js';
import { OWNER_REMOVAL_REASON, planOperatorConfiguredOwnerGrantSync } from './ownerGrantReconciliation.js';
import { usernameVariants } from './ownerGrantConfig.js';
import { createOwnerAclArtifactStore } from './ownerAclArtifacts.js';

const { Pool } = pg;
const OWNER_DB_NAME = process.env['OWNER_POSTGRES_DB'] ?? 'meshcore_owner_auth';
const ownerDatabaseApplicationName = String(process.env['OWNER_DATABASE_APPLICATION_NAME'] ?? 'meshcore-owner-auth').trim() || 'meshcore-owner-auth';
const ownerDatabaseStatementTimeoutMs = boundedIntegerSetting(
  'OWNER_DATABASE_STATEMENT_TIMEOUT_MS',
  process.env['OWNER_DATABASE_STATEMENT_TIMEOUT_MS'],
  30_000,
  0,
  3_600_000,
);
const mqttAuditMaxNodesPerUser = Math.min(
  4_096,
  Math.max(16, Number(process.env['MQTT_AUDIT_MAX_NODES_PER_USER'] ?? 256) || 256),
);
const mqttAuditRetentionDays = Math.min(
  365,
  Math.max(1, Number(process.env['MQTT_AUDIT_RETENTION_DAYS'] ?? 30) || 30),
);
const ownerSessionMaxPerUser = Math.min(
  100,
  Math.max(2, Number(process.env['OWNER_SESSION_MAX_PER_USER'] ?? 20) || 20),
);
const ownerSessionRetentionDays = Math.min(
  365,
  Math.max(7, Number(process.env['OWNER_SESSION_RETENTION_DAYS'] ?? 30) || 30),
);

function getPrimaryDatabaseUrl(): string {
  const raw = String(process.env['DATABASE_URL'] ?? '').trim();
  if (raw) return raw;
  const password = String(process.env['POSTGRES_PASSWORD'] ?? '');
  if (!password) throw new Error('DATABASE_URL or POSTGRES_PASSWORD is required');
  const url = new URL('postgresql://127.0.0.1:5432/meshcore');
  url.username = String(process.env['POSTGRES_USER'] ?? 'meshcore');
  url.password = password;
  url.hostname = String(process.env['POSTGRES_HOST'] ?? '127.0.0.1');
  url.port = String(process.env['POSTGRES_PORT'] ?? '5432');
  url.pathname = `/${String(process.env['POSTGRES_DB'] ?? 'meshcore')}`;
  return url.toString();
}
function withDatabaseName(connectionString: string, databaseName: string): string {
  const url = new URL(connectionString);
  url.pathname = `/${databaseName}`;
  return url.toString();
}

function getOwnerDatabaseUrl(): string {
  // The signed gateway has only an owner-store connection. Resolve an
  // explicit role URL before looking for a legacy primary database.
  return databaseUrlForRole('owner', process.env, '') ?? withDatabaseName(getPrimaryDatabaseUrl(), OWNER_DB_NAME);
}

// Consolidated migrations use core.owner_sessions. The standalone DEV store
// retains public.owner_sessions so existing sessions and privileges stay valid.
const ownerDatabaseUrl = new URL(getOwnerDatabaseUrl());
const ownerConnectionOptions = ownerDatabaseUrl.searchParams.get('options') ?? '';
ownerDatabaseUrl.searchParams.set('options',
  `${ownerConnectionOptions} -c search_path=pg_catalog,core,public,pg_temp`.trim());

const ownerPool = new Pool({
  connectionString: ownerDatabaseUrl.toString(),
  application_name: ownerDatabaseApplicationName,
  max: boundedIntegerSetting(
    'OWNER_DATABASE_POOL_MAX',
    process.env['OWNER_DATABASE_POOL_MAX'],
    3,
    1,
    32,
  ),
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 5_000,
  statement_timeout: ownerDatabaseStatementTimeoutMs,
  query_timeout: ownerDatabaseStatementTimeoutMs,
});

ownerPool.on('error', (err) => {
  console.error('[owner-auth] unexpected pool error', err.message);
});

export async function initOwnerAuthDb(): Promise<void> {
  // P1-9: the owner database and schema are provisioned by an explicit
  // migrate/operator step. The application must not CREATE DATABASE or DDL.
  console.warn('[owner-auth] startup schema initialisation is disabled; run the owner-auth migrate job');
}

// Bind authentication to the same account even if the last temporary
// device disappears and its handle is registered again during Argon2 work.
export async function ownerTrialId(username: string): Promise<string | null> {
  const account = await ownerPool.query('SELECT temporary_id FROM core.owner_accounts WHERE mqtt_username=$1',[username]);
  return account.rows[0]?.temporary_id ?? null;
}

export async function createOwnerSession(
  mqttUsername: string,
  ttlMs: number,
  expectedTrial?: string | null,
): Promise<{ sessionId: string; expiresAt: number }> {
  const normalized = mqttUsername.trim();
  if (!normalized) throw new Error('OWNER_SESSION_USERNAME_REQUIRED');
  if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0) throw new Error('OWNER_SESSION_TTL_INVALID');
  const sessionId = randomUUID();
  const expiresAt = Date.now() + ttlMs;
  let client: pg.PoolClient | undefined;
  try {
    client = await ownerPool.connect();
    await client.query('BEGIN');
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`owner-session:${normalized}`]);
    if (expectedTrial !== undefined) {
      const result = await client.query(`SELECT a.temporary_id FROM core.owner_accounts a
        WHERE a.mqtt_username=$1 AND a.is_active AND (a.temporary_id IS NULL OR EXISTS (
          SELECT FROM core.device_observers d WHERE d.mqtt_username=a.mqtt_username
            AND d.expires_at>clock_timestamp())) FOR SHARE`,[normalized]);
      if (!result.rowCount || (result.rows[0]?.temporary_id ?? null) !== expectedTrial) throw new Error('OWNER_LOGIN_CHANGED');
    }
    await client.query(
      `INSERT INTO owner_sessions (session_id, mqtt_username, created_at, last_seen_at, expires_at)
       VALUES ($1, $2, clock_timestamp(), clock_timestamp(), to_timestamp($3 / 1000.0))`,
      [sessionId, normalized, expiresAt],
    );
    await client.query(
      `WITH ranked AS (
         SELECT session_id,
                ROW_NUMBER() OVER (ORDER BY created_at DESC, session_id DESC) AS retained_rank
           FROM owner_sessions
          WHERE mqtt_username = $1
            AND revoked_at IS NULL
            AND expires_at > NOW()
       )
       UPDATE owner_sessions target
          SET revoked_at = NOW()
         FROM ranked
        WHERE target.session_id = ranked.session_id
          AND ranked.retained_rank > $2
          AND target.session_id <> $3`,
      [normalized, ownerSessionMaxPerUser, sessionId],
    );
    await client.query(
      `DELETE FROM owner_sessions
        WHERE (revoked_at IS NOT NULL OR expires_at <= NOW())
          AND COALESCE(revoked_at, expires_at) < NOW() - ($1 * INTERVAL '1 day')`,
      [ownerSessionRetentionDays],
    );
    await client.query('COMMIT');
  } catch (error) {
    await client?.query('ROLLBACK').catch(() => undefined);
    throw new Error('OWNER_SESSION_STORE_UNAVAILABLE', { cause: error });
  } finally {
    client?.release();
  }
  return { sessionId, expiresAt };
}

export async function isOwnerSessionActive(sessionId: string, mqttUsername: string): Promise<boolean> {
  const normalized = mqttUsername.trim();
  if (!sessionId || !normalized) return false;
  try {
    const result = await ownerPool.query<{ active: boolean }>(
      `SELECT EXISTS (
         SELECT 1
           FROM owner_sessions
          WHERE session_id = $1
            AND mqtt_username = $2
            AND revoked_at IS NULL
            AND expires_at > NOW()
       ) AS active`,
      [sessionId, normalized],
    );
    return result.rows[0]?.active === true;
  } catch (error) {
    throw new Error('OWNER_SESSION_STORE_UNAVAILABLE', { cause: error });
  }
}

export async function touchOwnerSession(sessionId: string): Promise<void> {
  if (!sessionId) return;
  await ownerPool.query(
    `UPDATE owner_sessions
        SET last_seen_at = NOW()
      WHERE session_id = $1
        AND revoked_at IS NULL
        AND expires_at > NOW()
        AND last_seen_at < NOW() - INTERVAL '5 minutes'`,
    [sessionId],
  );
}

export async function revokeOwnerSession(sessionId: string): Promise<void> {
  if (!sessionId) return;
  await ownerPool.query(
    `UPDATE owner_sessions
        SET revoked_at = NOW()
      WHERE session_id = $1
        AND revoked_at IS NULL`,
    [sessionId],
  );
}

export async function revokeOwnerSessionsForUsername(mqttUsername: string): Promise<void> {
  const normalized = mqttUsername.trim();
  if (!normalized) return;
  await ownerPool.query(
    `UPDATE owner_sessions
        SET revoked_at = NOW()
      WHERE mqtt_username = $1
        AND revoked_at IS NULL`,
    [normalized],
  );
}

export async function revokeAllOwnerSessions(): Promise<void> {
  await ownerPool.query(
    `UPDATE owner_sessions
        SET revoked_at = NOW()
      WHERE revoked_at IS NULL`,
  );
}

const effectiveOwnerGrant = `oan.verified_at IS NOT NULL
  AND ((oan.verification_method IN ('operator-config', 'operator-database', 'device-signature') AND oan.publishing_method='password')
    OR (oan.verification_method='usb-proof' AND oan.publishing_method IN ('none','device')))
  AND oan.revoked_at IS NULL
  AND oan.node_id ~ '^[0-9A-F]{64}$'`;

type GrantUse = 'portal' | 'password' | 'public';

// Portal ownership includes pending devices. Only the legacy method belongs
// in password ACLs. Public fan-out may additionally use approved signed keys.
function eligibleGrant(use: GrantUse) {
  if (use === 'portal') return process.env['UKMESH_DEVICE_ENV']==='dev' && process.env['UKMESH_DEVICE_TEMPORARY']==='true'
    ? `${effectiveOwnerGrant} AND (oan.publishing_method='password' OR EXISTS (
      SELECT FROM core.device_observers d WHERE d.node_id=oan.node_id AND d.mqtt_username=oan.mqtt_username
        AND (d.expires_at IS NULL OR d.expires_at>clock_timestamp())))`
    : effectiveOwnerGrant;
  const legacy = "(oa.login_method='mqtt' AND oan.publishing_method='password')";
  if (use === 'password') return `${effectiveOwnerGrant} AND ${legacy}`;
  if (use !== 'public') throw new Error('UNKNOWN_OWNER_GRANT_USE');
  return `${effectiveOwnerGrant} AND (${legacy} OR (oan.publishing_method='device'
    AND EXISTS (SELECT FROM core.device_observers d WHERE d.node_id=oan.node_id
      AND d.mqtt_username=oan.mqtt_username AND d.expires_at IS NULL AND d.state='trusted' AND d.trusted_at IS NOT NULL
      AND d.activated_at IS NOT NULL AND (d.migration IS NULL OR d.migration='signed'))))`;
}

export async function getOwnerNodeIdsForUsername(mqttUsername: string, use: GrantUse = 'portal'): Promise<string[]> {
  const normalized = mqttUsername.trim();
  if (!normalized) return [];
  const res = await ownerPool.query<{ node_id: string }>(
    `SELECT DISTINCT oan.node_id
     FROM core.owner_account_nodes oan
     JOIN core.owner_accounts oa ON oa.mqtt_username = oan.mqtt_username
     WHERE oa.is_active = true
       AND oan.mqtt_username = $1
       AND ${eligibleGrant(use)}
     ORDER BY oan.node_id ASC`,
    [normalized],
  );
  return res.rows.map((row) => row.node_id);
}

export type OwnerAuthorizationSnapshot = {
  mqttUsername: string;
  portalOnly?: boolean;
  isActive: boolean;
  nodeIds: string[];
};

export async function getOwnerAuthorizationSnapshot(use: GrantUse = 'portal'): Promise<OwnerAuthorizationSnapshot[]> {
  const result = await ownerPool.query<{
    mqtt_username: string;
    is_active: boolean;
    login_method: string;
    node_ids: string[];
  }>(
    `SELECT oa.mqtt_username,
            oa.is_active, oa.login_method,
            COALESCE(
              ARRAY_AGG(oan.node_id ORDER BY oan.node_id) FILTER (WHERE ${eligibleGrant(use)}),
              ARRAY[]::text[]
            ) AS node_ids
       FROM core.owner_accounts oa
       LEFT JOIN core.owner_account_nodes oan ON oan.mqtt_username = oa.mqtt_username
      GROUP BY oa.mqtt_username, oa.is_active, oa.login_method
      ORDER BY oa.mqtt_username ASC`,
  );
  return result.rows.map((row) => ({
    mqttUsername: row.mqtt_username,
    isActive: row.is_active,
    ...(row.login_method !== 'mqtt' ? { portalOnly: true } : {}),
    nodeIds: row.is_active ? row.node_ids : [],
  }));
}

export async function getOwnerAuthorizationInventory(): Promise<{
  accounts: Array<{
    mqttUsername: string;
    isActive: boolean;
    nodeId: string | null;
    verificationMethod: string | null;
    verifiedAt: string | null;
    revokedAt: string | null;
  }>;
  observations: Array<{ mqttUsername: string; nodeId: string; lastConnectedAt: string }>;
}> {
  const [accounts, observations] = await Promise.all([
    ownerPool.query<{
      mqtt_username: string;
      is_active: boolean;
      node_id: string | null;
      verification_method: string | null;
      verified_at: string | null;
      revoked_at: string | null;
    }>(
      `SELECT oa.mqtt_username, oa.is_active, oan.node_id, oan.verification_method,
              oan.verified_at, oan.revoked_at
         FROM core.owner_accounts oa
         LEFT JOIN core.owner_account_nodes oan ON oan.mqtt_username = oa.mqtt_username
        ORDER BY oa.mqtt_username, oan.node_id`,
    ),
    ownerPool.query<{
      mqtt_username: string;
      node_id: string;
      last_connected_at: string;
    }>(
      `SELECT mqtt_username, node_id, last_connected_at
         FROM core.mqtt_node_logins
        ORDER BY last_connected_at DESC
        LIMIT 10000`,
    ),
  ]);
  return {
    accounts: accounts.rows.map((row) => ({
      mqttUsername: row.mqtt_username,
      isActive: row.is_active,
      nodeId: row.node_id,
      verificationMethod: row.verification_method,
      verifiedAt: row.verified_at,
      revokedAt: row.revoked_at,
    })),
    observations: observations.rows.map((row) => ({
      mqttUsername: row.mqtt_username,
      nodeId: row.node_id,
      lastConnectedAt: row.last_connected_at,
    })),
  };
}

export async function closeOwnerAuthDb(): Promise<void> {
  await ownerPool.end();
}

export async function ensureOwnerAccount(mqttUsername: string): Promise<void> {
  const normalized = mqttUsername.trim();
  if (!normalized) return;
  await ownerPool.query(
    `INSERT INTO core.owner_accounts (mqtt_username, is_active, updated_at)
     VALUES ($1, true, NOW())
     ON CONFLICT (mqtt_username)
     DO UPDATE SET is_active = true, updated_at = NOW()`,
    [normalized],
  );
}

export type OwnerGrantVerificationMethod = 'operator-config' | 'operator-database' | 'device-signature';

type VerifiedOwnerGrantOptions = {
  verificationMethod: OwnerGrantVerificationMethod;
  actor: string;
  reason?: string;
  generation?: string;
  reauthorize?: boolean;
};

type GrantAuditInput = {
  mqttUsername: string;
  nodeId: string;
  eventType: 'grant' | 'revoke' | 'reauthorize';
  source: OwnerGrantVerificationMethod;
  actor: string;
  reason?: string;
  generation?: string;
};

async function insertGrantAudit(
  client: pg.PoolClient,
  input: GrantAuditInput,
): Promise<void> {
  await client.query(
    `INSERT INTO core.owner_grant_audit (
       event_id, mqtt_username, node_id, event_type, source, actor, reason, generation
     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
    [
      randomUUID(),
      input.mqttUsername,
      input.nodeId,
      input.eventType,
      input.source,
      input.actor,
      input.reason ?? null,
      input.generation ?? null,
    ],
  );
}

function normalizeGrant(mqttUsername: string, nodeId: string): { mqttUsername: string; nodeId: string } {
  const normalizedUsername = mqttUsername.trim();
  const normalizedNodeId = nodeId.trim().toUpperCase();
  if (!normalizedUsername || !/^[A-Za-z0-9_.@-]{1,128}$/.test(normalizedUsername)
    || !/^[0-9A-F]{64}$/.test(normalizedNodeId)) {
    throw new Error('INVALID_OWNER_GRANT');
  }
  return { mqttUsername: normalizedUsername, nodeId: normalizedNodeId };
}

async function writeVerifiedOwnerGrant(
  client: pg.PoolClient,
  grant: { mqttUsername: string; nodeId: string },
  options: VerifiedOwnerGrantOptions,
  wasRevoked: boolean,
): Promise<void> {
  await client.query(
    `INSERT INTO core.owner_account_nodes (
       mqtt_username, node_id, verification_method, verified_at, grant_id,
       revoked_at, revocation_reason, grant_generation, updated_at
     ) VALUES ($1, $2, $3, NOW(), $4, NULL, NULL, $5, NOW())
     ON CONFLICT (mqtt_username, node_id) DO UPDATE SET
       verification_method = EXCLUDED.verification_method,
       verified_at = NOW(),
       grant_id = EXCLUDED.grant_id,
       revoked_at = NULL,
       revocation_reason = NULL,
       grant_generation = EXCLUDED.grant_generation,
       updated_at = NOW()`,
    [grant.mqttUsername, grant.nodeId, options.verificationMethod, randomUUID(), options.generation ?? null],
  );
  await insertGrantAudit(client, {
    ...grant,
    eventType: wasRevoked ? 'reauthorize' : 'grant',
    source: options.verificationMethod,
    actor: options.actor,
    reason: options.reason,
    generation: options.generation,
  });
}

export async function upsertVerifiedOwnerGrant(
  mqttUsername: string,
  nodeId: string,
  options: VerifiedOwnerGrantOptions,
): Promise<void> {
  const grant = normalizeGrant(mqttUsername, nodeId);
  const client = await ownerPool.connect();
  try {
    await client.query('BEGIN');
    await client.query(
      `INSERT INTO core.owner_accounts (mqtt_username, is_active, updated_at)
       VALUES ($1, TRUE, NOW())
       ON CONFLICT (mqtt_username) DO UPDATE SET is_active = TRUE, updated_at = NOW()`,
      [grant.mqttUsername],
    );
    const existing = await client.query<{ revoked_at: string | null; revocation_reason: string | null }>(
      `SELECT revoked_at, revocation_reason FROM core.owner_account_nodes
        WHERE mqtt_username = $1 AND node_id = $2
        FOR UPDATE`,
      [grant.mqttUsername, grant.nodeId],
    );
    const wasRevoked = Boolean(existing.rows[0]?.revoked_at);
    // A stale config plan can race a removal after the initial snapshot.
    if (wasRevoked && options.verificationMethod === 'operator-config'
        && existing.rows[0]?.revocation_reason === OWNER_REMOVAL_REASON) {
      await client.query('ROLLBACK');
      return;
    }
    if (wasRevoked && !options.reauthorize) throw new Error('OWNER_GRANT_REAUTHORIZATION_REQUIRED');

    await writeVerifiedOwnerGrant(client, grant, options, wasRevoked);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export type OwnerProvisioningMode = 'create' | 'watch' | 'link';

async function ownerProvisioningState(
  client: pg.PoolClient,
  username: string,
  mode: OwnerProvisioningMode,
): Promise<{ exists: boolean; activeKeys: string[]; unavailableKeys: Set<string> }> {
  // Serialize CLI provisioning with the browser reservation and proof transactions.
  await client.query("SELECT pg_advisory_xact_lock(hashtext('mqtt-enrollment-proofs'))");
  const reserved = await client.query(`SELECT 1 FROM core.device_claims
      WHERE mqtt_username=ANY($1::text[]) AND NOT additional AND expires_at>now()
    UNION ALL SELECT 1 FROM core.owner_accounts WHERE mqtt_username=ANY($1::text[]) AND login_method<>'mqtt'`,
    [usernameVariants(username)]);
  if (reserved.rowCount) throw new Error('OWNER_ACCOUNT_RESERVED');
  const account = await client.query<{ is_active: boolean }>(
    'SELECT is_active FROM core.owner_accounts WHERE mqtt_username = $1 FOR UPDATE',
    [username],
  );
  const entry = account.rows[0];
  if (mode === 'create' && entry) throw new Error('OWNER_ACCOUNT_ALREADY_EXISTS');
  if (mode === 'link' && !entry) throw new Error('OWNER_ACCOUNT_NOT_FOUND');
  if (entry && !entry.is_active) throw new Error('OWNER_ACCOUNT_INACTIVE');
  const grants = entry ? await client.query<{ node_id: string; verified: boolean }>(
    `SELECT oan.node_id, COALESCE(${effectiveOwnerGrant} AND oan.publishing_method='password', false) AS verified
     FROM core.owner_account_nodes oan WHERE oan.mqtt_username = $1 ORDER BY oan.node_id FOR UPDATE`,
    [username],
  ) : { rows: [] };
  const activeKeys = grants.rows.filter((row) => row.verified).map((row) => row.node_id);
  if (mode === 'link' && !activeKeys.length) throw new Error('OWNER_ACCOUNT_REQUIRES_FIRST_GRANT');
  return { exists: Boolean(entry), activeKeys, unavailableKeys: new Set(grants.rows.filter((row) => !row.verified).map((row) => row.node_id)) };
}

/** Existing owner and grant rows coordinate with the running reconciler. A
 * confirmed batch is all or nothing, and retried approvals keep their audit. */
export async function provisionConfirmedOwnerGrants(input: {
  username: string;
  mode: OwnerProvisioningMode;
  approval?: { nodeIds: string[]; actor: string; configuredKeys: string[] };
}): Promise<string[]> {
  if (!/^[A-Za-z0-9_.@-]{1,128}$/.test(input.username)) throw new Error('INVALID_OWNER_GRANT');
  const client = await ownerPool.connect();
  try {
    await client.query('BEGIN');
    const state = await ownerProvisioningState(client, input.username, input.mode);
    const activeKeys = new Set(state.activeKeys);
    const approval = input.approval;
    if (approval) {
      const granted = [...new Set(approval.nodeIds.map((id) => normalizeGrant(input.username, id).nodeId))];
      if (!granted.length || !approval.actor.trim()) throw new Error('OWNER_PROVISIONING_APPROVAL_REQUIRED');
      const newKeys = granted.filter((id) => !activeKeys.has(id));
      if (newKeys.some((id) => state.unavailableKeys.has(id) || approval.configuredKeys.includes(id))) {
        throw new Error('OWNER_GRANT_REVIEW_REQUIRED');
      }
      if (input.mode === 'watch' && activeKeys.size > 0
        && (newKeys.length > 0 || granted.length !== activeKeys.size)) {
        throw new Error('OWNER_ACCOUNT_ALREADY_LINKED');
      }
      if (!state.exists) {
        // A concurrent writer creating the same account must be reviewed in a
        // fresh transaction, rather than reactivating or overwriting its rows.
        await client.query('INSERT INTO core.owner_accounts (mqtt_username) VALUES ($1)', [input.username]);
      }
      for (const nodeId of newKeys) {
        await writeVerifiedOwnerGrant(client, { mqttUsername: input.username, nodeId }, {
          verificationMethod: 'operator-database', actor: approval.actor,
          reason: 'confirmed node key in operator provisioning',
        }, false);
        activeKeys.add(nodeId);
      }
    }
    await client.query('COMMIT');
    return [...activeKeys];
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export async function syncOperatorConfiguredOwnerGrants(
  grants: Array<{ mqttUsername: string; nodeId: string }>,
  generation: string,
): Promise<void> {
  const normalized = grants.map((grant) => normalizeGrant(grant.mqttUsername, grant.nodeId));
  const current = await ownerPool.query<{
    mqtt_username: string;
    node_id: string;
    revocation_reason: string | null;
    revoked_at: string | Date | null;
    verification_method: string | null;
    grant_generation: string | null;
    updated_at: string | Date | null;
  }>(
    `SELECT mqtt_username, node_id, revoked_at, revocation_reason, verification_method, grant_generation, updated_at
       FROM core.owner_account_nodes`,
  );

  const actions = planOperatorConfiguredOwnerGrantSync(
    normalized,
    current.rows.map((row) => ({
      revocationReason: row.revocation_reason,
      mqttUsername: row.mqtt_username,
      nodeId: row.node_id,
      revokedAt: row.revoked_at,
      verificationMethod: row.verification_method,
      grantGeneration: row.grant_generation,
      updatedAt: row.updated_at,
    })),
    generation,
  );

  for (const action of actions) {
    if (action.type === 'upsert') {
      await upsertVerifiedOwnerGrant(action.grant.mqttUsername, action.grant.nodeId, {
        verificationMethod: 'operator-config',
        actor: 'config-reconciler',
        reason: action.reauthorize ? 'restored from operator configuration' : undefined,
        generation,
        reauthorize: action.reauthorize,
      });
      continue;
    }
    await revokeOwnerGrant(action.grant.mqttUsername, action.grant.nodeId, {
      actor: 'config-reconciler',
      reason: 'removed from operator configuration',
      generation,
    });
  }
}

export async function revokeOwnerGrant(
  mqttUsername: string,
  nodeId: string,
  options: { actor: string; reason: string; generation?: string },
): Promise<void> {
  const grant = normalizeGrant(mqttUsername, nodeId);
  const client = await ownerPool.connect();
  try {
    await client.query('BEGIN');
    // Serialize concurrent removals so the last one sees all earlier revocations.
    await client.query('SELECT mqtt_username FROM core.owner_accounts WHERE mqtt_username = $1 FOR UPDATE', [grant.mqttUsername]);
    const updated = await client.query<{ verification_method: OwnerGrantVerificationMethod }>(
      `UPDATE core.owner_account_nodes
          SET revoked_at = NOW(), revocation_reason = $3, updated_at = NOW()
        WHERE mqtt_username = $1 AND node_id = $2 AND revoked_at IS NULL
      RETURNING verification_method`,
      [grant.mqttUsername, grant.nodeId, options.reason],
    );
    if (updated.rowCount) {
      await insertGrantAudit(client, {
        ...grant,
        eventType: 'revoke',
        source: updated.rows[0]?.verification_method ?? 'operator-database',
        actor: options.actor,
        reason: options.reason,
        generation: options.generation,
      });
      const remaining = await client.query<{ active: boolean }>(
        `SELECT EXISTS (
           SELECT 1
             FROM core.owner_account_nodes oan
             JOIN core.owner_accounts oa ON oa.mqtt_username = oan.mqtt_username
            WHERE oan.mqtt_username = $1
              AND oa.is_active = TRUE
              AND ${effectiveOwnerGrant}
         ) AS active`,
        [grant.mqttUsername],
      );
      if (remaining.rows[0]?.active !== true) {
        await client.query(
          `UPDATE owner_sessions
              SET revoked_at = NOW()
            WHERE mqtt_username = $1
              AND revoked_at IS NULL`,
          [grant.mqttUsername],
        );
      }
    }
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export async function recordUntrustedMqttNodeObservation(mqttUsername: string, nodeId: string): Promise<void> {
  const normalizedUsername = mqttUsername.trim();
  const normalizedNodeId = nodeId.trim().toUpperCase();
  if (!normalizedUsername || !/^[0-9A-F]{64}$/.test(normalizedNodeId)) return;
  const client = await ownerPool.connect();
  try {
    await client.query('BEGIN');
    await client.query(
      'SELECT pg_advisory_xact_lock(hashtext($1))',
      [`mqtt-audit:${normalizedUsername}`],
    );
    await client.query(
      `INSERT INTO core.mqtt_node_logins (mqtt_username, node_id, last_connected_at)
       VALUES ($1, $2, NOW())
       ON CONFLICT (mqtt_username, node_id) DO UPDATE SET last_connected_at = NOW()`,
      [normalizedUsername, normalizedNodeId],
    );
    await client.query(
      `DELETE FROM core.mqtt_node_logins
        WHERE last_connected_at < NOW() - ($1 * INTERVAL '1 day')`,
      [mqttAuditRetentionDays],
    );
    await client.query(
      `WITH ranked AS (
         SELECT mqtt_username,
                node_id,
                ROW_NUMBER() OVER (
                  PARTITION BY mqtt_username
                  ORDER BY last_connected_at DESC, node_id
                ) AS retained_rank
           FROM core.mqtt_node_logins
          WHERE mqtt_username = $1
       )
       DELETE FROM core.mqtt_node_logins target
        USING ranked
        WHERE target.mqtt_username = ranked.mqtt_username
          AND target.node_id = ranked.node_id
          AND ranked.retained_rank > $2`,
      [normalizedUsername, mqttAuditMaxNodesPerUser],
    );
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export type OwnerAclStateUpdate = {
  desiredGeneration?: string;
  renderedGeneration?: string;
  appliedGeneration?: string;
  lastError?: string | null;
  verified?: boolean;
};

export async function updateOwnerAclState(update: OwnerAclStateUpdate): Promise<void> {
  await ownerPool.query(
    `UPDATE core.owner_acl_state SET
       desired_generation = COALESCE($1, desired_generation),
       rendered_generation = COALESCE($2, rendered_generation),
       applied_generation = COALESCE($3, applied_generation),
       desired_at = CASE WHEN $1::text IS NULL THEN desired_at ELSE NOW() END,
       rendered_at = CASE WHEN $2::text IS NULL THEN rendered_at ELSE NOW() END,
       applied_at = CASE WHEN $3::text IS NULL THEN applied_at ELSE NOW() END,
       last_verified_at = CASE WHEN $5::boolean THEN NOW() ELSE last_verified_at END,
       last_error = $4,
       updated_at = NOW()
     WHERE singleton = TRUE`,
    [
      update.desiredGeneration ?? null,
      update.renderedGeneration ?? null,
      update.appliedGeneration ?? null,
      update.lastError ?? null,
      update.verified ?? false,
    ],
  );
}

export async function getOwnerAclReadiness(): Promise<{
  desiredGeneration: string | null;
  renderedGeneration: string | null;
  appliedGeneration: string | null;
  lastVerifiedAt: string | null;
  lastError: string | null;
}> {
  const result = await ownerPool.query<{
    desired_generation: string | null;
    rendered_generation: string | null;
    applied_generation: string | null;
    last_verified_at: string | null;
    last_error: string | null;
  }>(
    `SELECT desired_generation, rendered_generation, applied_generation,
            last_verified_at, last_error
       FROM core.owner_acl_state
      WHERE singleton = TRUE`,
  );
  const row = result.rows[0];
  return {
    desiredGeneration: row?.desired_generation ?? null,
    renderedGeneration: row?.rendered_generation ?? null,
    appliedGeneration: row?.applied_generation ?? null,
    lastVerifiedAt: row?.last_verified_at ?? null,
    lastError: row?.last_error ?? null,
  };
}

const ownerAclArtifactStore = createOwnerAclArtifactStore((sql, params) => ownerPool.query(sql, params));
export const getAppliedOwnerAclArtifact = ownerAclArtifactStore.getApplied;
export const saveOwnerAclArtifact = ownerAclArtifactStore.save;

export async function withEnrollmentTransaction<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  const client = await ownerPool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally { client.release(); }
}

export async function recordDeviceGrant(client: pg.PoolClient, username: string, nodeId: string, additional: boolean) {
  // Coordinate also with operator writes which predate the enrollment table.
  await client.query('LOCK TABLE core.owner_account_nodes IN SHARE ROW EXCLUSIVE MODE');
  const existing = await client.query('SELECT 1 FROM core.owner_account_nodes WHERE node_id=$1', [nodeId]);
  if (existing.rowCount) return false;
  if (additional) {
    const active = await client.query('SELECT 1 FROM core.owner_accounts WHERE mqtt_username=$1 AND is_active FOR UPDATE', [username]);
    if (!active.rowCount) return false;
  } else {
    const created = await client.query('INSERT INTO core.owner_accounts(mqtt_username) VALUES ($1) ON CONFLICT DO NOTHING', [username]);
    if (!created.rowCount) return false;
  }
  await writeVerifiedOwnerGrant(client, { mqttUsername: username, nodeId }, {
    verificationMethod: 'device-signature', actor: 'mqtt-enrollment', reason: 'verified local device challenge',
  }, false);
  return true;
}

/** A dedicated connection keeps LISTEN outside the bounded transaction pool. */
export async function listenForDeviceDisconnects(disconnect: (lease: string) => void, lost: () => void) {
  const client = new pg.Client({ connectionString: ownerDatabaseUrl.toString(), connectionTimeoutMillis: 5000 });
  client.on('notification', event => { if (event.payload) disconnect(event.payload); });
  client.on('error', lost);
  try {
    await client.connect();
    await client.query('LISTEN device_disconnect');
    return () => client.end();
  } catch (error) {
    await client.end().catch(() => undefined);
    throw error;
  }
}
