import { createHash, createHmac, randomBytes, randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import { parseAcl, readAclFile } from '../mqtt/aclManager.js';
import { enrollmentSessionHash, verifyEnrollmentSignature } from '../owner/enrollmentProof.js';
import { checkUsername, InvalidEnrollmentUsername } from '../owner/enrollmentStore.js';
import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';
import { parseOwnerGrantConfig, usernameVariants } from '../owner/ownerGrantConfig.js';
import type { OwnerSession } from '../owner/ownerSession.js';
import { checkDeviceStore } from './store.js';
import { DeviceError, iatas, origin, type DeviceConfig } from './config.js';
import { incident } from './abuse.js';
import { newPortalPassword } from './password.js';

type Operation = 'register'|'link'|'migrate';
type Start = { publicKey: string; operation: Operation; iata: string; handle?: string };
export type Binding = { id: string; session: string; owner: OwnerSession | null };
type Claim = {
  id: string; digest: string; mqtt_username: string; additional: boolean; node_id: string; operation: Operation;
  iata: string; proved_at: Date | null; delivered_at: Date | null; configured_at: Date | null;
};
const conflict = () => new DeviceError('ownership_conflict');
const registrationLock = "SELECT pg_advisory_xact_lock(hashtext('mqtt-enrollment-proofs'))";

const validHandle = (name:unknown):name is string => typeof name==='string' && /^[a-z][a-z0-9-]{0,23}$/.test(name);

// Advisory only. Start and proof still check the name under the registration lock.
export async function checkHandle(handle: unknown) {
  if (!validHandle(handle)) throw new DeviceError('handle_unavailable',422);
  await available(handle);
  await transaction(client=>assertNameFree(client,handle));
}

async function available(name: string) {
  try { await checkUsername(name); }
  catch (error) {
    if (error instanceof InvalidEnrollmentUsername) throw new DeviceError('handle_unavailable', 422);
    throw error;
  }
}

// A reload between proof and the first request for credentials can resume
// only that undelivered claim, in the original browser, until its deadline.
export async function pendingDelivery(session?: string) {
  if (!session || !/^[0-9a-f]{64}$/.test(session)) return undefined;
  return transaction(async client => {
    const row = (await client.query(`SELECT c.id,c.mqtt_username,c.node_id,c.iata,c.expires_at
      FROM core.device_claims c JOIN core.owner_accounts a USING(mqtt_username)
      WHERE c.origin=$1 AND c.session_hash=$2 AND NOT c.additional AND c.operation='register'
        AND c.proved_at IS NOT NULL AND c.delivered_at IS NULL AND c.expires_at>clock_timestamp()
        AND a.is_active AND a.portal_verifier IS NULL AND a.login_method='argon2id'`,
      [origin,enrollmentSessionHash(session)])).rows[0];
    if (!row) return undefined;
    return { id:row.id, username:row.mqtt_username, iata:row.iata,
      device:createHash('sha256').update(row.node_id).digest('hex'), expires:row.expires_at.getTime() };
  });
}

export async function startClaim(input: Start, owner: OwnerSession | null, config: DeviceConfig) {
  if (!config.registration) throw new DeviceError('unavailable', 404);
  const { publicKey, operation, handle } = input;
  const iata=operation==='link'?null:input.iata;
  if (typeof publicKey !== 'string' || !/^[0-9a-f]{64}$/i.test(publicKey) || (operation!=='link' && !iatas.some(code => code === iata))
    || !['register','link','migrate'].includes(operation) || (operation !== 'register' && !owner)
    || (operation === 'migrate' && !config.migration)) throw new DeviceError('invalid_request', 400);
  if (handle !== undefined && (owner || !validHandle(handle))) {
    throw new DeviceError('handle_unavailable', 422);
  }
  const username = owner?.mqttUsername ?? handle ?? 'obs-' + randomBytes(10).toString('hex');
  if (!owner) await available(username);
  const id = randomUUID();
  const key = publicKey.toUpperCase();
  const session = randomBytes(32).toString('hex');
  const browser = enrollmentSessionHash(session);
  const account = owner ? enrollmentSessionHash(owner.sid) : null;
  const expires = Date.now() + config.challengeMs;
  const digest = createHash('sha256').update(JSON.stringify([origin, browser, account, id, key, username, operation,
    iata, expires, randomBytes(32).toString('hex')])).digest('hex');
  await transaction(async client => {
    await client.query(registrationLock);
    await checkDeviceStore(client);
    await client.query('DELETE FROM core.device_claims WHERE expires_at <= now()');
    if (!owner) await assertNameFree(client, username);
    const inserted = await client.query(`INSERT INTO core.device_claims
      (id,session_hash,digest,origin,node_id,mqtt_username,additional,owner_session_hash,iata,operation,expires_at)
      SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11 WHERE (SELECT count(*) FROM core.device_claims)<2048`,
    [id, browser, digest, origin, key, username, !!owner, account, iata, operation, new Date(expires)]);
    if (!inserted.rowCount) throw new DeviceError('capacity', 429);
  });
  return { id, session, expires, digest, username };
}

async function assertNameFree(client: PoolClient, name: string, except?: string) {
  const taken = await client.query(`SELECT 1 FROM core.owner_accounts WHERE mqtt_username=ANY($1::text[])
    UNION ALL SELECT 1 FROM core.mqtt_enrollments WHERE mqtt_username=ANY($1::text[]) AND (state='queued' OR expires_at>now())
    UNION ALL SELECT 1 FROM core.device_claims WHERE mqtt_username=ANY($1::text[]) AND expires_at>now() AND id IS DISTINCT FROM $2`,
  [usernameVariants(name), except ?? null]);
  if (taken.rowCount) throw new DeviceError('handle_unavailable', 422);
}

export async function readClaim(client: PoolClient, binding: Binding, lock = true): Promise<Claim> {
  if (typeof binding.id !== 'string' || !/^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/.test(binding.id)
    || !/^[a-f0-9]{64}$/.test(binding.session)) throw new DeviceError('expired', 410);
  const claim = (await client.query<Claim>(`SELECT * FROM core.device_claims WHERE id=$1 AND session_hash=$2
    AND origin=$3 AND owner_session_hash IS NOT DISTINCT FROM $4 AND expires_at>clock_timestamp()
    ${lock ? 'FOR UPDATE' : ''}`, [binding.id, enrollmentSessionHash(binding.session), origin,
    binding.owner ? enrollmentSessionHash(binding.owner.sid) : null])).rows[0];
  if (!claim || (claim.additional ? claim.mqtt_username : null) !== (binding.owner?.mqttUsername ?? null)) {
    throw new DeviceError('expired', 410);
  }
  return claim;
}

function checkLegacyAuthority(key: string) {
  const acl = parseAcl(readAclFile());
  if (acl.errors.length || acl.duplicateUsers.length) throw new DeviceError('inventory', 503);
  if (parseOwnerGrantConfig(process.env['OWNER_MQTT_USERNAME_MAP'] ?? '').some(grant => grant.nodeId === key)
    || acl.stanzas.some(stanza => stanza.directives.some(d => d.line.toUpperCase().split('/').includes(key)))) throw conflict();
}

async function createGrant(client: PoolClient, claim: Claim, config: DeviceConfig) {
  const { node_id: key, mqtt_username: username, additional, operation } = claim;
  if (operation === 'migrate') throw conflict();
  checkLegacyAuthority(key);
  const secret = process.env['OWNER_COOKIE_SECRET'];
  if (config.temporary && !secret) throw new DeviceError('unavailable',503);
  const quotaKey = config.temporary && secret ? createHmac('sha256',secret)
    .update('dev-registration-quota:').update(username).digest() : null;
  const volume = (await client.query(`SELECT count(*) FILTER (WHERE mqtt_username=$1) AS total,
    count(*) FILTER (WHERE mqtt_username=$1 AND expires_at IS NULL AND registered_at>now()-interval '1 day')
      + (SELECT count(*) FROM core.device_registration_limits WHERE registered_at>now()-interval '1 day' AND account_hash=$2) AS daily,
    count(*) FILTER (WHERE expires_at IS NULL AND registered_at>now()-interval '1 day')
      + (SELECT count(*) FROM core.device_registration_limits WHERE registered_at>now()-interval '1 day') AS global
    FROM core.device_observers WHERE previous_method IS NULL`, [username,quotaKey])).rows[0];
  if (+volume.global >= config.global) throw new DeviceError('capacity',429);
  if (+volume.total >= config.devices || +volume.daily >= config.daily) {
    const exception = await client.query(`UPDATE core.device_observers SET exception_until=NULL WHERE node_id=(
      SELECT node_id FROM core.device_observers WHERE mqtt_username=$1 AND exception_until>now()
        AND state NOT IN ('revoked','quarantined') ORDER BY exception_until LIMIT 1 FOR UPDATE)`,[username]);
    if (!exception.rowCount) throw new DeviceError('capacity',429);
  }
  if (!additional) {
    await assertNameFree(client, username, claim.id);
    await client.query("INSERT INTO core.owner_accounts(mqtt_username,login_method,temporary_id) VALUES ($1,'argon2id',$2)",
      [username, config.temporary ? randomUUID() : null]);
  }
  await client.query(`INSERT INTO core.owner_account_nodes
    (mqtt_username,node_id,verification_method,verified_at,grant_id,publishing_method)
    VALUES ($1,$2,'usb-proof',now(),$3,'none')`, [username, key, randomUUID()]);
  await client.query(`INSERT INTO core.owner_grant_audit(event_id,mqtt_username,node_id,event_type,source,actor,reason)
    VALUES ($1,$2,$3,'grant','usb-proof','device-enrollment','Verified over USB')`, [randomUUID(), username, key]);
  await client.query(`INSERT INTO core.device_observers(node_id,mqtt_username,iata,registered_at,expires_at)
    SELECT $1,$2,$3,t,CASE WHEN $4::boolean THEN t+interval '1 hour' END FROM (SELECT clock_timestamp() AS t) stamp`,
    [key, username, claim.iata, config.temporary]);
  if (quotaKey) await client.query('INSERT INTO core.device_registration_limits(account_hash) VALUES ($1)',[quotaKey]);
}

export async function proveClaim(binding: Binding, signature: string, config: DeviceConfig, setupName?: string) {
  if (setupName !== undefined && (typeof setupName !== 'string' || !setupName || setupName.trim() !== setupName
      || Buffer.byteLength(setupName) > 31 || /[\p{Cc}\p{Cs}\u2028\u2029]/u.test(setupName))) {
    throw new DeviceError('invalid_request',400);
  }
  if (!config.registration) throw new DeviceError('unavailable', 404);
  const claim = await transaction(client => readClaim(client, binding, false));
  if (claim.proved_at || typeof signature !== 'string' || !await verifyEnrollmentSignature(claim.node_id, claim.digest, signature)) {
    throw new DeviceError('invalid_proof');
  }
  if (!claim.additional) {
    try { await available(claim.mqtt_username); }
    catch (error) {
      // A racing successful proof can create this very account between our
      // first read and the inventory check. Report a replay consistently.
      if ((await transaction(client=>readClaim(client,binding,false))).proved_at) throw new DeviceError('used');
      throw error;
    }
  }
  return transaction(async client => {
    await client.query(registrationLock);
    const row = await readClaim(client, binding);
    if (row.proved_at) throw new DeviceError('used');
    const { mqtt_username: username, node_id: key, operation } = row;
    if (operation === 'migrate' && !config.migration) throw conflict();
    await client.query('LOCK TABLE core.owner_account_nodes IN SHARE ROW EXCLUSIVE MODE');
    if (row.additional && !(await client.query('SELECT 1 FROM core.owner_accounts WHERE mqtt_username=$1 AND is_active FOR UPDATE',
      [username])).rowCount) throw conflict();
    const existing = await client.query(`SELECT n.mqtt_username,n.revoked_at,n.verification_method,n.verified_at,
      n.publishing_method,d.state,d.iata,d.migration,d.expires_at<=clock_timestamp() AS expired FROM core.owner_account_nodes n
      LEFT JOIN core.device_observers d USING(node_id,mqtt_username) WHERE n.node_id=$1`, [key]);
    if ((await client.query("SELECT 1 FROM core.mqtt_enrollments WHERE node_id=$1 AND state='queued'", [key])).rowCount) throw conflict();
    if (!existing.rowCount) await createGrant(client, row, config);
    else {
      const grant = existing.rows[0];
      if (grant.expired || !row.additional || existing.rowCount !== 1 || grant.mqtt_username !== username || grant.revoked_at || !grant.verified_at
        || ['revoked','quarantined'].includes(grant.state)) throw conflict();
      if (operation === 'migrate') {
        if (grant.publishing_method !== 'password' || !['operator-config','operator-database','device-signature'].includes(grant.verification_method)
          || (grant.state && (grant.migration !== 'testing' || grant.iata !== row.iata))) throw conflict();
        await client.query(`INSERT INTO core.device_observers(node_id,mqtt_username,iata,migration,previous_method)
          VALUES ($1,$2,$3,'testing',$4) ON CONFLICT (node_id) DO NOTHING`, [key, username, row.iata, grant.verification_method]);
      } else if (operation !== 'link' && (grant.migration === 'barrier' || grant.publishing_method === 'password' || !grant.state
          || (grant.publishing_method === 'device' && grant.iata !== row.iata))) throw conflict();
    }
    // Owner-only display hint. Never use this to group keys or update public nodes.
    if (setupName) await client.query(`UPDATE core.owner_account_nodes SET setup_name=$3
      WHERE mqtt_username=$1 AND node_id=$2`, [username,key,setupName]);
    await client.query(`UPDATE core.device_claims SET proved_at=clock_timestamp(),expires_at=now()+interval '40 minutes'
      WHERE id=$1`, [row.id]);
    return { username, credentials: !row.additional, linked: operation === 'link' };
  }).catch(async error => {
    if (error instanceof DeviceError && error.category==='ownership_conflict') {
      // Only a valid USB signature can flag competing control. No IP,
      // supplied name, digest or signature enters the investigation record.
      await transaction(async client=>{
        const other=await client.query(`SELECT 1 FROM core.device_observers
          WHERE node_id=$1 AND mqtt_username<>$2 FOR UPDATE`,[claim.node_id,claim.mqtt_username]);
        if (other.rowCount) await incident(client,claim.node_id,'ownership_conflict',false,new Date());
      });
    }
    throw error;
  });
}

export async function deliverCredentials(binding: Binding) {
  return transaction(async client => {
    const claim = await readClaim(client, binding);
    if (!claim.proved_at || claim.additional || claim.delivered_at) throw new DeviceError('delivery_unavailable', 410);
    // Generate only at delivery. There is no copy to retrieve or password replacement path.
    const { password, verifier } = await newPortalPassword();
    const updated = await client.query(`UPDATE core.owner_accounts a SET portal_verifier=$1,updated_at=now()
      WHERE mqtt_username=$2 AND login_method='argon2id' AND portal_verifier IS NULL AND is_active
      AND EXISTS (SELECT FROM core.owner_account_nodes n WHERE n.node_id=$3 AND n.mqtt_username=a.mqtt_username
        AND n.revoked_at IS NULL AND n.verification_method='usb-proof')`, [verifier, claim.mqtt_username, claim.node_id]);
    if (!updated.rowCount) throw conflict();
    await client.query('UPDATE core.device_claims SET delivered_at=now() WHERE id=$1', [claim.id]);
    return { username: claim.mqtt_username, password };
  });
}

export async function activateClaim(binding: Binding, key: string, config: DeviceConfig) {
  if (!config.registration || !config.transport) throw new DeviceError('unavailable', 503);
  return transaction(async client => {
    const claim = await readClaim(client, binding);
    if (claim.operation === 'link' || claim.node_id !== key || !claim.proved_at || (!claim.additional && !claim.delivered_at)
      || (claim.operation === 'migrate' && !config.migration)) throw conflict();
    const grant = await client.query(`SELECT n.publishing_method,d.migration,d.iata FROM core.owner_account_nodes n
      JOIN core.owner_accounts a USING(mqtt_username) JOIN core.device_observers d USING(node_id,mqtt_username)
      WHERE n.node_id=$1 AND n.mqtt_username=$2 AND n.revoked_at IS NULL AND a.is_active
        AND (d.expires_at IS NULL OR d.expires_at>clock_timestamp())
        AND d.state NOT IN ('revoked','quarantined') FOR UPDATE OF d,n`, [key, claim.mqtt_username]);
    const current = grant.rows[0];
    const migrating = claim.operation === 'migrate';
    if (!current || current.migration === 'barrier' || (migrating ? current.migration !== 'testing' : current.publishing_method === 'password')
      || (current.publishing_method !== 'none' && claim.iata !== current.iata)) throw conflict();
    if (claim.configured_at) return { active: true };
    if (!migrating) await client.query("UPDATE core.owner_account_nodes SET publishing_method='device' WHERE node_id=$1 AND mqtt_username=$2", [key, claim.mqtt_username]);
    await client.query(`UPDATE core.device_observers SET iata=$2,activated_at=now(),session_id=NULL,session_until=NULL,
      revision=revision+1 WHERE node_id=$1`, [key, claim.iata]);
    await client.query('UPDATE core.device_claims SET configured_at=now() WHERE id=$1', [claim.id]);
    return { active: true };
  });
}
