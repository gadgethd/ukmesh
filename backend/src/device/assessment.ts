import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';
import { day, matchAllowance, network, type DeviceConfig } from './config.js';
import { checkStreams } from './abuse.js';
import { gauges, outcomes } from './metrics.js';

export const policy = 'rx-corroboration-v1';
export type Totals = { distinct: number; matched: number; owners: number; hours: number; serious: number };

export function shortfalls(totals: Totals) {
  const reasons = [];
  if (totals.distinct < 100) reasons.push('volume');
  if (totals.matched < 30) reasons.push('overlap');
  if (totals.owners < 2) reasons.push('owners');
  if (totals.hours < 6) reasons.push('hours');
  if (totals.serious) reasons.push('incident');
  return reasons;
}

// Witness eligibility is enforced twice. Only qualified sightings enter the
// index. At decision time the same grant must still hold and remain trusted.
export async function evidence(client: PoolClient, key: string, owner: string, first: Date, end: Date) {
  const start = new Date(Math.max(first.getTime(),end.getTime()-7*day));
  const result = (await client.query<{ distinct: number; matched: number; witnesses: string[]; timeline: number[]; serious: number }>(
    `WITH candidate AS MATERIALIZED (
       SELECT packet_id,network,received_at FROM core.device_receipts
         WHERE node_id=$1 AND network=$6 AND received_at >= $2 AND received_at < $3
     ), matches AS MATERIALIZED (
       SELECT c.packet_id,c.received_at,w.mqtt_username FROM candidate c
         JOIN core.device_witnesses w ON w.network=c.network AND w.packet_id=c.packet_id
          AND w.received_at BETWEEN c.received_at-interval '30 seconds' AND c.received_at+interval '30 seconds'
         JOIN core.owner_account_nodes n ON n.node_id=w.node_id AND n.mqtt_username=w.mqtt_username
         JOIN core.owner_accounts a ON a.mqtt_username=n.mqtt_username
         LEFT JOIN core.device_observers d ON d.node_id=w.node_id
       WHERE w.node_id<>$1 AND w.mqtt_username<>$4 AND n.revoked_at IS NULL AND a.is_active
         AND n.verified_at IS NOT NULL AND n.verified_at<=w.received_at
         AND NOT EXISTS (SELECT 1 FROM core.owner_account_nodes other
           JOIN core.owner_accounts b ON b.mqtt_username=other.mqtt_username
           WHERE other.node_id=w.node_id AND other.mqtt_username<>w.mqtt_username
             AND other.revoked_at IS NULL AND b.is_active)
         AND ((w.source='legacy' AND a.login_method='mqtt' AND n.publishing_method='password'
             AND n.verification_method IN ('operator-config','operator-database','device-signature')
             AND (d.node_id IS NULL OR d.migration IN ('testing','rollback')))
           OR (w.source='signed' AND n.publishing_method='device' AND n.verification_method='usb-proof'
             AND d.mqtt_username=w.mqtt_username AND d.state='trusted' AND d.witness_at<=w.received_at))
     ), earliest AS (
       SELECT packet_id,floor(extract(epoch FROM (min(received_at)-$5::timestamptz))/3600)::int AS hour
       FROM matches GROUP BY packet_id
     )
     SELECT (SELECT count(DISTINCT packet_id)::int FROM candidate) AS distinct,
       (SELECT count(*)::int FROM earliest) AS matched,
       ARRAY(SELECT DISTINCT mqtt_username FROM matches ORDER BY mqtt_username) AS witnesses,
       ARRAY(SELECT DISTINCT hour FROM earliest ORDER BY hour) AS timeline,
       (SELECT count(*)::int FROM core.device_incidents WHERE node_id=$1 AND serious AND resolved_at IS NULL) AS serious`,
    [key,start,end,owner,first,network])).rows[0]!;
  const { distinct,matched,serious,witnesses,timeline } = result;
  return { start, totals: { distinct, matched, owners: witnesses.length, hours: timeline.length, serious }, witnesses, timeline };
}

export async function audit(client: PoolClient, key: string, actor: string, action: string, previous: string | null,
  state: string, reason: string, at = new Date()) {
  await client.query(`INSERT INTO core.device_audit(id,node_id,actor,action,previous_state,new_state,reason,occurred_at)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, [randomUUID(),key,actor,action,previous,state,reason,at]);
}

export async function assessOne(client: PoolClient, config: DeviceConfig, clock?: Date, key?: string) {
  const now=clock ?? new Date();
  const watermark = (await client.query(`SELECT count(*)::int AS sources,min(complete_through) AS through,
    max(lost_through) AS lost FROM core.device_watermark`)).rows[0];
  if (watermark.sources !== 2 || !watermark.through) return false;
  const due = Math.min(now.getTime(),watermark.through.getTime())-matchAllowance;
  const row = (await client.query(`SELECT d.node_id,d.mqtt_username,d.state,d.next_check,d.first_rx_at,d.extend_through
    FROM core.device_observers d JOIN core.owner_account_nodes n USING(node_id,mqtt_username)
    JOIN core.owner_accounts a USING(mqtt_username)
    WHERE d.expires_at IS NULL AND d.state IN ('probation','review') AND d.next_check <= $1 AND d.first_rx_at IS NOT NULL
      AND ($2::text IS NULL OR d.node_id=$2) AND (d.migration IS NULL OR d.migration='signed') AND n.publishing_method='device'
      AND n.verification_method='usb-proof' AND n.verified_at IS NOT NULL AND n.revoked_at IS NULL AND a.is_active
    ORDER BY d.next_check,d.node_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`, [new Date(due),key ?? null])).rows[0];
  if (!row) return false;
  const end = row.next_check as Date;
  const first = row.first_rx_at as Date;
  await checkStreams(client,row.node_id,new Date(Math.max(first.getTime(),end.getTime()-7*day)),end,now);
  const { totals,start } = await evidence(client,row.node_id,row.mqtt_username,first,end);
  const reasons = shortfalls(totals);
  // A missing watermark stalls the worker above. Irrecoverable gaps are
  // materialised separately so later complete windows can still qualify.
  if (watermark.lost && watermark.lost.getTime() >= start.getTime()-matchAllowance) reasons.push('incomplete');
  if (row.extend_through && row.extend_through >= end) reasons.push('operator_extension');
  if (!config.promotion) reasons.push('manual_only');
  const approve = !reasons.length;
  const review = row.state === 'review' || end.getTime()-first.getTime() >= 7*day;
  const outcome = approve ? 'approved' : review ? 'review' : 'extended';
  const state = approve ? 'trusted' : review ? 'review' : 'probation';
  // Backlog processing can take time. Never backdate public authority to
  // the start of the worker run or to a historical window boundary.
  const decided=clock ?? new Date();
  await client.query(`INSERT INTO core.device_windows(node_id,start_at,end_at,assessed_at,policy,outcome,totals,reasons)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, [row.node_id,start,end,decided,policy,outcome,totals,reasons]);
  await client.query(`UPDATE core.device_observers SET state=$2,next_check=$3,trusted_at=$4,witness_at=$5,
    revision=revision+1 WHERE node_id=$1`, [row.node_id,state,approve ? null : new Date(end.getTime()+day),
    approve ? decided : null, approve ? new Date(decided.getTime()+config.maturityMs) : null]);
  await audit(client,row.node_id,'assessment',outcome,row.state,state,reasons.join(', ') || policy,decided);
  return outcome;
}

export async function assess(config: DeviceConfig, now?: Date, limit = 256) {
  if (!config.transport) return 0;
  let assessed = 0;
  while (assessed < limit) {
    const outcome = await transaction(client => assessOne(client,config,now));
    if (!outcome) break;
    outcomes.inc({ operation: 'assessment', outcome });
    assessed++;
  }
  return assessed;
}

export async function maintainEvidence(now: Date) {
  await transaction(async client => {
    // Protect missed boundaries until summaries exist. Storage reservations
    // independently bound growth when assessments or cleanup are unavailable.
    const end = (await client.query(`SELECT least($1::timestamptz, min(next_check)) AS cutoff
      FROM core.device_observers WHERE state IN ('review','probation')`, [now])).rows[0].cutoff as Date;
    const cutoff = new Date(end.getTime()-7*day-matchAllowance);
    for (const table of ['device_receipts','device_witnesses'] as const) {
      const removed = await client.query(`WITH deleted AS (
          DELETE FROM core.${table} WHERE ctid IN (
            SELECT ctid FROM core.${table} WHERE received_at<$1 LIMIT 20000)
          RETURNING ${table === 'device_receipts' ? "'signed'::text AS source" : 'source'})
        SELECT source,count(*)::int AS amount FROM deleted GROUP BY source`, [cutoff]);
      for (const row of removed.rows) await client.query(
        'UPDATE core.device_watermark SET stored=greatest(0,stored-$2) WHERE source=$1', [row.source,row.amount]);
    }
    await client.query('DELETE FROM core.device_tokens WHERE expires_at<$1', [now]);
    await client.query('DELETE FROM core.device_claims WHERE expires_at<$1', [now]);
    const expiry = new Date(now.getTime()-90*day);
    await client.query('DELETE FROM core.device_windows WHERE assessed_at<$1', [expiry]);
    await client.query('DELETE FROM core.device_audit WHERE occurred_at<$1', [expiry]);
    await client.query('DELETE FROM core.device_incidents WHERE resolved_at<$1', [expiry]);
    const health = (await client.query(`SELECT count(*) FILTER(WHERE state='review') AS reviews,
      count(*) FILTER(WHERE state='probation') AS probation,
      greatest(0,extract(epoch FROM ($1::timestamptz-min(next_check)))) AS lag,
      (SELECT count(*) FROM core.device_incidents WHERE resolved_at IS NULL) AS incidents,
      (SELECT sum(stored) FROM core.device_watermark) AS evidence_rows,
      pg_total_relation_size('core.device_receipts') AS private_bytes FROM core.device_observers`, [now])).rows[0];
    for (const [measurement,value] of Object.entries(health)) gauges.set({ measurement }, Number(value));
  });
}
