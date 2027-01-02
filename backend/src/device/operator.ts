import { createHash, randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import { parseAcl, readAclFile } from '../mqtt/aclManager.js';
import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';
import { validateDecisionReason } from '../operations/operatorOperations.js';
import { assessOne, evidence } from './assessment.js';
import { DeviceError, type DeviceConfig } from './config.js';

const states = ['registered','probation','review','trusted','quarantined','revoked'];
const allowed = ['approve','extend','reassess','resolve','quarantine','restore','revoke','begin-cutover',
  'finish-cutover','rollback','allow-extra'];
const bad = () => new DeviceError('invalid_action', 400);
const denied = () => new DeviceError('ineligible');
const hash = (value: string) => createHash('sha256').update(value).digest('hex');
function checkKey(key: string) {
  if (!/^[0-9A-F]{64}$/.test(key)) throw new DeviceError('not_found', 404);
}

export async function verificationQueue(query: Record<string,unknown>) {
  const { state='', iata='', flags='', age='', offset='0' } = query;
  if (typeof state !== 'string' || (state && !states.includes(state)) ||
      typeof iata !== 'string' || (iata && !/^[A-Z]{3}$/.test(iata)) ||
      typeof flags !== 'string' || (flags && flags !== 'open') ||
      typeof age !== 'string' || (age && !/^\d{1,4}$/.test(age)) ||
      typeof offset !== 'string' || !/^\d{1,6}$/.test(offset)) throw new DeviceError('invalid_filter',400);
  return transaction(async client => {
    const items = await client.query(`WITH queue AS (
      SELECT d.node_id AS key,d.mqtt_username AS owner,d.state,d.iata,d.registered_at,d.next_check,d.migration,
        floor(extract(epoch FROM (now()-d.registered_at))/3600)::int AS age_hours,
        (SELECT count(*)::int FROM core.device_incidents i WHERE i.node_id=d.node_id AND resolved_at IS NULL) AS flags,
        (SELECT totals FROM core.device_windows w WHERE w.node_id=d.node_id ORDER BY end_at DESC LIMIT 1) AS totals
      FROM core.device_observers d WHERE ($1='' OR d.state=$1) AND ($2='' OR d.iata=$2)
        AND d.registered_at<=now()-$3::int*interval '1 hour'
    ) SELECT * FROM queue WHERE ($4='' OR flags>0)
      ORDER BY flags DESC,(state='review') DESC,registered_at,key LIMIT 51 OFFSET $5`, [state,iata,Number(age),flags,Number(offset)]);
    return { items: items.rows.slice(0,50), more:items.rows.length>50, offset:Number(offset) };
  });
}

export async function verificationDetail(key: string, config: DeviceConfig) {
  checkKey(key);
  return transaction(async client => {
    await client.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
    const row = (await client.query(`SELECT d.mqtt_username AS owner,d.state,d.revision,d.iata,d.registered_at,
      d.first_rx_at,d.last_rx_at,d.next_check,d.trusted_at,d.witness_at,d.migration,d.extend_through,
      d.last_status_at,d.authenticated_at,coalesce(d.session_until>now(),false) AS connected,n.publishing_method
      FROM core.device_observers d JOIN core.owner_account_nodes n USING(node_id,mqtt_username)
      WHERE d.node_id=$1`,[key])).rows[0];
    if (!row) throw new DeviceError('not_found',404);
    const result = await evidence(client,key,row.owner,row.first_rx_at ?? row.registered_at,new Date());
    const incidents = await client.query(`SELECT id,category,serious,detected_at,resolved_at FROM core.device_incidents
      WHERE node_id=$1 ORDER BY resolved_at NULLS FIRST,detected_at DESC LIMIT 100`,[key]);
    const windows = await client.query(`SELECT start_at,end_at,assessed_at,policy,outcome,totals,reasons
      FROM core.device_windows WHERE node_id=$1 ORDER BY end_at DESC LIMIT 90`,[key]);
    const audit = await client.query(`SELECT occurred_at,actor,action,previous_state,new_state,reason
      FROM core.device_audit WHERE node_id=$1 ORDER BY occurred_at DESC LIMIT 100`,[key]);
    return { key,...row,...result,incidents:incidents.rows,windows:windows.rows,history:audit.rows,canMigrate:config.migration,canPromote:config.transport&&config.promotion };
  });
}

async function confirmBarrier(client: PoolClient, key: string, since: Date) {
  const active = await client.query(`SELECT a.content_sha256 FROM core.owner_acl_state s
    JOIN core.owner_acl_artifacts a ON a.generation=s.applied_generation
    WHERE singleton AND s.desired_generation=s.applied_generation AND s.rendered_generation=s.applied_generation
      AND s.last_error IS NULL AND s.last_verified_at>=$1 AND s.applied_at>=$1 AND a.mode='apply' FOR SHARE`,[since]);
  if (!active.rowCount) throw new DeviceError('awaiting_acl');
  const content = readAclFile();
  const parsed = parseAcl(content);
  if (hash(content) !== active.rows[0].content_sha256 || content.toUpperCase().includes(key)
    || parsed.duplicateUsers.length || parsed.errors.length) throw new DeviceError('awaiting_acl');
}

type Input = { action?: unknown; revision?: unknown; reason?: unknown; confirmed?: unknown;
  incident?: unknown; barrierDrained?: unknown };
type Mutation = { actor:{ id:string }; idempotencyKey:string };

export async function verificationAction(key: string, input: Input, mutation: Mutation, config: DeviceConfig) {
  checkKey(key);
  const { action,revision,incident,confirmed,barrierDrained } = input;
  if (!config.operator || typeof action !== 'string' || !allowed.includes(action)
    || !Number.isSafeInteger(revision) || confirmed !== true) throw bad();
  let reason: string;
  try { reason = validateDecisionReason(input.reason); } catch { throw bad(); }
  // Reject pasted credentials and identifiers before writing a reason to
  // the audit trail. The incident category and fixture reference suffice.
  if (/(?:password|secret|api[_ -]?key|token|authorization)\s*[:=]|\bbearer\s|\b[\da-f]{64,}\b|https?:\/\/|-----BEGIN |[a-z0-9_-]{40,}/i.test(reason)
    || /(?:^|[^\w-])(?=[\w-]{0,23}[A-Z])(?=[\w-]{0,23}[a-z])[\w-]{24}(?![\w-])/.test(reason)) throw bad();
  if (action==='resolve' && (typeof incident!=='string' || !/^[a-f0-9-]{36}$/.test(incident))) throw bad();
  if (action==='finish-cutover' && barrierDrained!==true) throw bad();
  const actor = mutation.actor.id;
  const requestId = hash(mutation.idempotencyKey);
  const requestHash = hash(JSON.stringify([actor,key,action,revision,incident,reason,barrierDrained]));
  return transaction(async client => {
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))',[requestId]);
    const replay = (await client.query('SELECT request_hash,new_state FROM core.device_audit WHERE request_id=$1',[requestId])).rows[0];
    if (replay) {
      if (replay.request_hash!==requestHash) throw new DeviceError('idempotency_key_reused');
      return { state:replay.new_state, replay:true };
    }
    const row = (await client.query(`SELECT d.*,n.publishing_method,n.revoked_at,a.is_active
      FROM core.device_observers d JOIN core.owner_account_nodes n USING(node_id,mqtt_username)
      JOIN core.owner_accounts a USING(mqtt_username) WHERE d.node_id=$1 FOR UPDATE OF d,n`,[key])).rows[0];
    if (!row) throw new DeviceError('not_found',404);
    if (row.expires_at && !['quarantine','revoke','resolve'].includes(action)) throw denied();
    if (revision!==row.revision) throw new DeviceError('refresh_required');
    const current = row.state as string;
    const testing = row.migration==='testing';
    const barrier = row.migration==='barrier';
    const approved = row.migration==='signed';
    const restricted = current==='revoked' || current==='quarantined';
    const active = row.is_active && !row.revoked_at && row.migration!=='rollback';
    const candidate = active && ['review','probation'].includes(current) && row.publishing_method==='device';
    const serious = (await client.query(`SELECT 1 FROM core.device_incidents WHERE node_id=$1
      AND serious AND resolved_at IS NULL LIMIT 1`,[key])).rowCount;
    const now = new Date();
    let state = current;
    if (action==='approve') {
      if (!candidate || serious || !row.first_rx_at || !config.transport || !config.promotion) throw denied();
      state='trusted';
      await client.query('UPDATE core.device_observers SET next_check=NULL,trusted_at=$2,witness_at=$3 WHERE node_id=$1',
        [key,now,new Date(now.getTime()+config.maturityMs)]);
    } else if (action==='extend') {
      if (!candidate || !row.next_check || row.extend_through>=row.next_check) throw denied();
      // Materialise the original boundary, explicitly deferring promotion for that window.
      await client.query('UPDATE core.device_observers SET extend_through=next_check WHERE node_id=$1',[key]);
    } else if (action==='reassess') {
      if (!candidate || !config.transport || !await assessOne(client,config,undefined,key)) throw new DeviceError('not_due');
      state=(await client.query('SELECT state FROM core.device_observers WHERE node_id=$1',[key])).rows[0].state;
    } else if (action==='resolve') {
      if (!(await client.query(`UPDATE core.device_incidents SET resolved_at=$3
        WHERE node_id=$1 AND id::text=$2 AND resolved_at IS NULL`,[key,incident,now])).rowCount) throw denied();
    } else if (action==='quarantine' || action==='revoke') {
      if (current==='revoked' || (current==='quarantined' && action==='quarantine') || row.migration==='rollback') throw denied();
      state=action==='revoke'?'revoked':'quarantined';
      // A restriction during a private migration test must also withdraw
      // the old write grant. Its ACL must converge before any restoration.
      if (testing) {
        await client.query(`UPDATE core.device_observers SET migration='barrier',barrier_at=clock_timestamp()
          WHERE node_id=$1`,[key]);
        await client.query(`UPDATE core.owner_account_nodes SET publishing_method='none',verification_method='usb-proof',
          updated_at=now() WHERE node_id=$1 AND mqtt_username=$2`,[key,row.mqtt_username]);
      }
      await client.query(`UPDATE core.device_observers SET next_check=NULL,session_id=NULL,session_until=NULL,
        trusted_at=NULL,witness_at=NULL WHERE node_id=$1`,[key]);
      await client.query('DELETE FROM core.device_claims WHERE node_id=$1',[key]);
    } else if (action==='restore') {
      if (!restricted || !active || serious || testing) throw denied();
      if (barrier) {
        if (!config.migration || barrierDrained!==true || !row.barrier_at) throw denied();
        await confirmBarrier(client,key,row.barrier_at);
        // Revocation broke continuity. Resuming requires a new private epoch.
        await client.query("UPDATE core.device_observers SET migration='signed' WHERE node_id=$1",[key]);
        await client.query(`UPDATE core.owner_account_nodes SET publishing_method='device',updated_at=now()
          WHERE node_id=$1 AND mqtt_username=$2`,[key,row.mqtt_username]);
      }
      // A new epoch begins at the next eligible reception. No automatic resurrection.
      state='registered';
      await client.query(`UPDATE core.device_observers SET first_rx_at=NULL,last_rx_at=NULL,authenticated_at=NULL,
        last_status_at=NULL,extend_through=NULL,next_check=NULL WHERE node_id=$1`,[key]);
    } else if (action==='allow-extra') {
      if (!active || restricted) throw denied();
      await client.query(`UPDATE core.device_observers SET exception_until=now()+interval '24 hours' WHERE node_id=$1`,[key]);
    } else {
      if (!config.migration || !active || !row.previous_method || restricted) throw denied();
      if (action==='begin-cutover') {
        if (!testing || !row.authenticated_at || !row.last_rx_at || row.last_rx_at<row.activated_at || serious) throw denied();
        await client.query(`UPDATE core.device_observers SET migration='barrier',barrier_at=clock_timestamp(),
          session_id=NULL,session_until=NULL WHERE node_id=$1`,[key]);
        await client.query(`UPDATE core.owner_account_nodes SET publishing_method='none',verification_method='usb-proof',
          updated_at=now() WHERE node_id=$1 AND mqtt_username=$2`,[key,row.mqtt_username]);
      } else if (action==='finish-cutover') {
        if (!barrier || serious || !config.transport || !config.promotion) throw denied();
        await confirmBarrier(client,key,row.barrier_at);
        state='trusted';
        await client.query(`UPDATE core.device_observers SET migration='signed',trusted_at=$2,witness_at=$2 WHERE node_id=$1`,[key,new Date()]);
        await client.query(`UPDATE core.owner_account_nodes SET publishing_method='device',updated_at=now()
          WHERE node_id=$1 AND mqtt_username=$2`,[key,row.mqtt_username]);
      } else {
        if (serious || (!testing && !barrier && !(approved && current==='trusted'))) throw denied();
        state='registered';
        await client.query(`UPDATE core.device_observers SET migration='rollback',session_id=NULL,session_until=NULL,
          trusted_at=NULL,witness_at=NULL,next_check=NULL,activated_at=NULL WHERE node_id=$1`,[key]);
        await client.query(`UPDATE core.owner_account_nodes SET publishing_method='password',verification_method=$3,
          updated_at=now() WHERE node_id=$1 AND mqtt_username=$2`,[key,row.mqtt_username,row.previous_method]);
      }
      await client.query('DELETE FROM core.device_claims WHERE node_id=$1',[key]);
    }
    await client.query('UPDATE core.device_observers SET state=$2,revision=revision+1 WHERE node_id=$1',[key,state]);
    await client.query(`INSERT INTO core.device_audit(id,node_id,actor,action,previous_state,new_state,reason,request_id,request_hash)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,[randomUUID(),key,actor,action,current,state,reason,requestId,requestHash]);
    return { state,replay:false };
  });
}
