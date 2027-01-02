import { pbkdf2Sync, randomBytes } from 'node:crypto';
import type { PoolClient } from 'pg';
import { recordDeviceGrant, withEnrollmentTransaction } from './ownerAuth.js';
import { enrollmentPassword, enrollmentSessionHash, newEnrollment, verifyEnrollmentSignature } from './enrollmentProof.js';
import { allowedEmptyAclUsers, configuredPublicFeedReaders, parseOwnerGrantConfig, unmanagedAclUsers, usernameVariants } from './ownerGrantConfig.js';
import { deviceConfig } from '../device/config.js';
import { parseAcl, readAclFile, userExistsInAclContent } from '../mqtt/aclManager.js';

export class InvalidEnrollmentUsername extends Error {}

function reservedUsername(username: string) {
  const candidates = usernameVariants(username);
  const acl = readAclFile();
  return [
    process.env['MQTT_USERNAME']?.trim() || 'backend', ...unmanagedAclUsers(),
    ...configuredPublicFeedReaders(), ...allowedEmptyAclUsers(),
    ...parseOwnerGrantConfig(process.env['OWNER_MQTT_USERNAME_MAP'] ?? '').map(grant => grant.mqttUsername),
  ].some(name => candidates.includes(name)) || candidates.some(name => userExistsInAclContent(acl, name));
}

function requestBrokerWorker(path: string, body: object) {
  const token = process.env['OWNER_ACL_RELOAD_TOKEN'];
  if (!token || token.length < 32) throw new Error('Missing broker worker authentication');
  return fetch(new URL(path, process.env['OWNER_ACL_RELOAD_URL']), {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(5000),
    headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
}

const occupiedUsername = `SELECT 1 FROM core.owner_accounts WHERE mqtt_username = ANY($1::text[])
  UNION ALL SELECT 1 FROM core.mqtt_enrollments WHERE mqtt_username = ANY($1::text[]) AND state<>'challenge'
    AND (state='queued' OR expires_at>now())`;

// The browser claim expires independently of a proved broker job. The broker
// may have persisted the credential before a reload acknowledgement was lost.
async function expireBrowserClaims(client: PoolClient) {
  await client.query("DELETE FROM core.mqtt_enrollments WHERE expires_at<=now() AND state<>'queued'");
  await client.query("UPDATE core.mqtt_enrollments SET delivery_salt=NULL WHERE expires_at<=now() AND state='queued' AND delivery_salt IS NOT NULL");
}

export async function checkUsername(username: string) {
  if (reservedUsername(username) || await withEnrollmentTransaction(async client =>
    Boolean((await client.query(occupiedUsername, [usernameVariants(username)])).rowCount))) throw new InvalidEnrollmentUsername();
  const response = await requestBrokerWorker('/username-available', { username });
  if (response.status === 409) throw new InvalidEnrollmentUsername();
  if (response.status !== 204) throw new Error('Broker username check unavailable');
}

export function startEnrollment(origin: string, key: string, owner: string | null, handle?: string) {
  const request = newEnrollment(origin, key, owner, handle);
  return withEnrollmentTransaction(async client => {
    await client.query("SELECT pg_advisory_xact_lock(hashtext('mqtt-enrollment-cap'))");
    await expireBrowserClaims(client);
    if (deviceConfig().enabled) {
      await client.query("SELECT pg_advisory_xact_lock(hashtext('mqtt-enrollment-proofs'))");
      if (!owner && (await client.query(`SELECT 1 FROM core.device_claims
        WHERE mqtt_username=ANY($1::text[]) AND expires_at>now()`,[usernameVariants(request.username)])).rowCount) {
        throw new InvalidEnrollmentUsername();
      }
      // An owner-only password never has a matching password broker identity.
      if (owner && (await client.query("SELECT 1 FROM core.owner_accounts WHERE mqtt_username=$1 AND login_method<>'mqtt'",[owner])).rowCount) return null;
    }
    const row = await client.query(`INSERT INTO core.mqtt_enrollments
      (id,session_hash,digest,node_id,mqtt_username,additional,expires_at)
      SELECT $1,$2,$3,$4,$5,$6,$7 WHERE (SELECT count(*) FROM core.mqtt_enrollments) < 2048`,
    [request.id, enrollmentSessionHash(request.session), request.digest, key, request.username, !!owner, new Date(request.expires)]);
    return row.rowCount ? request : null;
  });
}

export function getEnrollment(session: string) {
  return withEnrollmentTransaction(async client => (await client.query<{
    id: string; digest: string; node_id: string; mqtt_username: string; additional: boolean;
    state: string; issued_at: Date; delivery_salt: string | null;
  }>('SELECT id,digest,node_id,mqtt_username,additional,state,issued_at,delivery_salt FROM core.mqtt_enrollments WHERE session_hash=$1 AND expires_at>now()',
  [enrollmentSessionHash(session)])).rows[0]);
}

export async function confirmEnrollment(session: string, signature: string, owner: string | null) {
  const row = await getEnrollment(session);
  if (!row || ((row.additional ? row.mqtt_username : null) !== owner)) return false;
  if (!await verifyEnrollmentSignature(row.node_id, row.digest, signature)) return false;
  if (row.state !== 'challenge') return true;
  const configured = parseOwnerGrantConfig(process.env['OWNER_MQTT_USERNAME_MAP'] ?? '');
  if (!row.additional && reservedUsername(row.mqtt_username)) throw new InvalidEnrollmentUsername();
  if (configured.some(grant => grant.nodeId === row.node_id)) return false;
  const acl = readAclFile();
  const existingAcl = parseAcl(acl);
  if (existingAcl.errors.length || existingAcl.duplicateUsers.length) return false;
  if (existingAcl.stanzas.some(stanza => stanza.directives.some(d =>
    d.line.toUpperCase().split('/').includes(row.node_id)))) return false;
  const deliverySalt = 'v2:' + randomBytes(32).toString('hex');
  const salt = randomBytes(12);
  const hash = '$7$101$' + salt.toString('base64') + '$' +
    pbkdf2Sync(enrollmentPassword(session, deliverySalt), salt, 101, 64, 'sha512').toString('base64');
  return withEnrollmentTransaction(async client => {
    const locked = await client.query('SELECT state FROM core.mqtt_enrollments WHERE id=$1 AND expires_at>clock_timestamp() FOR UPDATE', [row.id]);
    if (!locked.rowCount) return false;
    if (locked.rows[0].state !== 'challenge') return true;
    await client.query("SELECT pg_advisory_xact_lock(hashtext('mqtt-enrollment-proofs'))");
    const volume = await client.query(`SELECT
      (SELECT count(*) FROM core.mqtt_enrollments WHERE state='queued') +
      (SELECT count(*) FROM core.owner_grant_audit WHERE source='device-signature'
       AND event_type='grant' AND occurred_at > now() - interval '1 day') AS total`);
    if (Number(volume.rows[0].total) >= 256) throw new EnrollmentCapacityError();

    if (deviceConfig().enabled && !row.additional && (await client.query(`SELECT 1 FROM core.device_claims
        WHERE mqtt_username=ANY($1::text[]) AND expires_at>now()`,[usernameVariants(row.mqtt_username)])).rowCount) {
      throw new InvalidEnrollmentUsername();
    }
    if (!row.additional && (await client.query(occupiedUsername, [usernameVariants(row.mqtt_username)])).rowCount) {
      throw new InvalidEnrollmentUsername();
    }
    const occupied = await client.query('SELECT 1 FROM core.owner_account_nodes WHERE node_id=$1 UNION ALL SELECT 1 FROM core.mqtt_enrollments WHERE node_id=$1 AND state<>$2', [row.node_id, 'challenge']);
    if (occupied.rowCount) return false;
    if (row.additional && !await recordDeviceGrant(client, row.mqtt_username, row.node_id, true)) return false;
    await client.query(`UPDATE core.mqtt_enrollments SET state=$2,password_hash=$3,delivery_salt=$4,expires_at=now()+interval '30 minutes' WHERE id=$1`,
    [row.id, row.additional ? 'installed' : 'queued', row.additional ? null : hash, row.additional ? null : deliverySalt]);
    return true;
  });
}

export async function installQueuedCredential() {
  return withEnrollmentTransaction(async client => {
    await expireBrowserClaims(client);
    const job = (await client.query<{id: string; node_id: string; mqtt_username: string; password_hash: string}>(`
      SELECT id,node_id,mqtt_username,password_hash FROM core.mqtt_enrollments WHERE state='queued'
      ORDER BY issued_at LIMIT 1 FOR UPDATE SKIP LOCKED`)).rows[0];
    if (!job) return;
    await client.query('SAVEPOINT credential_install');
    if (!await recordDeviceGrant(client, job.mqtt_username, job.node_id, false)) {
      await client.query("UPDATE core.mqtt_enrollments SET state='challenge',delivery_salt=NULL,password_hash=NULL WHERE id=$1", [job.id]);
      return;
    }
    const response = await requestBrokerWorker('/enroll', { username: job.mqtt_username, hash: job.password_hash });
    if (response.status === 409) {
      await client.query('ROLLBACK TO SAVEPOINT credential_install');
      await client.query("UPDATE core.mqtt_enrollments SET state='challenge',delivery_salt=NULL,password_hash=NULL WHERE id=$1", [job.id]);
      return;
    }
    if (response.status !== 204) throw new Error('Broker enrollment worker unavailable');
    await client.query("UPDATE core.mqtt_enrollments SET state='installed',password_hash=NULL WHERE id=$1", [job.id]);
    return true;
  });
}

export function deliverEnrollment(id: string) {
  return withEnrollmentTransaction(async client => Boolean((await client.query(
    `UPDATE core.mqtt_enrollments e SET state='delivered',delivery_salt=NULL WHERE id=$1
       AND state='installed' AND expires_at>now() AND EXISTS (
         SELECT 1 FROM core.owner_accounts a JOIN core.owner_account_nodes n USING(mqtt_username)
         WHERE a.mqtt_username=e.mqtt_username AND a.is_active AND n.node_id=e.node_id
           AND n.verification_method='device-signature' AND n.verified_at IS NOT NULL AND n.revoked_at IS NULL)`, [id])).rowCount));
}

export class EnrollmentCapacityError extends Error {}
