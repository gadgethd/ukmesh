import { ActivityMonitor, incident } from './abuse.js';
export { incident } from './abuse.js';
import type { PoolClient } from 'pg';
import type { IPublishPacket } from 'mqtt-packet';
import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';
import { DeviceError, type DeviceConfig } from './config.js';
import { gauges, outcomes, timeToFirstRx } from './metrics.js';
import { authorizedDevice } from './sessions.js';
import { validatePublish, type Accepted } from './wire.js';
import type { Delivery } from './relay.js';

export type Sighting = { key: string; packetId: string; at: number };
type Source = 'legacy'|'signed';
export async function advance(client: PoolClient, source: Source, through: number, lost?: number) {
  await client.query(`INSERT INTO core.device_watermark AS w(source,complete_through,lost_through) VALUES ($1,$2,$3)
    ON CONFLICT (source) DO UPDATE SET complete_through=greatest(w.complete_through,excluded.complete_through),
      lost_through=greatest(w.lost_through,excluded.lost_through,
        CASE WHEN w.complete_through>'epoch' AND w.complete_through<excluded.complete_through-interval '90 seconds'
          THEN excluded.complete_through+interval '30 seconds' END)`, [source,new Date(through),lost ? new Date(lost) : null]);
}

async function reserve(client: PoolClient, source: Source, count: number, max: number, at: number) {
  await client.query(`INSERT INTO core.device_watermark(source,complete_through) VALUES ($1,'epoch') ON CONFLICT DO NOTHING`, [source]);
  const result = await client.query(`UPDATE core.device_watermark SET stored=stored+$2 WHERE source=$1 AND stored+$2<=$3`,
    [source,count,max]);
  if (result.rowCount) return true;
  await client.query(`UPDATE core.device_watermark SET lost_through=greatest(lost_through,$2) WHERE source=$1`, [source,new Date(at)]);
  outcomes.inc({ operation: 'storage', outcome: 'full' });
  return false;
}

const monitor = new ActivityMonitor();
export const forgetActivity = (key: string) => monitor.forget(key);

async function recordRx(client: PoolClient, key: string, packetId: string, at: Date, config: DeviceConfig) {
  if (!await reserve(client,'signed',1,config.maxRows,at.getTime())) return;
  const id = Buffer.from(packetId,'hex');
  const inserted = await client.query(`INSERT INTO core.device_receipts(network,packet_id,node_id,received_at)
    VALUES ($4,$1,$2,$3) ON CONFLICT DO NOTHING`, [id,key,at,config.network]);
  if (!inserted.rowCount) {
    await client.query("UPDATE core.device_watermark SET stored=stored-1 WHERE source='signed'");
    return;
  }

}

// Authenticated relay only. This is the sole call site into normal processing.
// Queued and delayed observations are gated by the original gateway receipt.
export async function routeSigned(event: Delivery, config: DeviceConfig, publish: (packet: Accepted) => Promise<void>, now = Date.now()) {
  if (!config.transport || !Number.isSafeInteger(event.receivedAt) || !Number.isSafeInteger(event.sequence)
    || event.receivedAt > now || event.receivedAt < now-30_000) throw new DeviceError('delay');
  const accepted = await validatePublish({ cmd: 'publish', topic: event.topic, payload: event.payload,
    qos: 0, retain: event.topic.endsWith('/status'), dup: false } satisfies IPublishPacket,
  event.key, event.iata, event.receivedAt);
  const at = new Date(event.receivedAt);
  const allow = await transaction(async client => {
    const record = (await client.query(`UPDATE core.device_observers d SET last_sequence=$3
      FROM core.owner_account_nodes n JOIN core.owner_accounts a USING(mqtt_username)
      WHERE d.node_id=n.node_id AND d.mqtt_username=n.mqtt_username AND d.node_id=$1 AND d.session_id=$2
        AND d.last_sequence<$3 AND d.iata=$4 AND d.session_until>clock_timestamp()
        AND d.activated_at<=$5 AND ${authorizedDevice}
      RETURNING d.state,d.migration,d.mqtt_username,d.registered_at,d.first_rx_at,d.trusted_at,d.witness_at,d.expires_at`,
    [event.key,event.session,event.sequence,event.iata,at])).rows[0];
    if (!record || (record.migration === 'testing' && !config.migration)) throw new DeviceError('stale_session');
    for (const [category,serious] of monitor.observe(event.key,accepted,event.receivedAt)) {
      await incident(client,event.key,category,serious,at);
    }
    const trusted = !record.expires_at && record.state === 'trusted' && record.trusted_at && at > record.trusted_at && record.migration !== 'testing';
    if (!accepted.packetId) {
      await client.query('UPDATE core.device_observers SET last_status_at=greatest(last_status_at,$2) WHERE node_id=$1', [event.key,at]);
    } else if (accepted.rx) {
      const first = !record.first_rx_at;
      await client.query(`UPDATE core.device_observers SET
        revision=revision+CASE WHEN first_rx_at IS NULL THEN 1 ELSE 0 END,
        first_rx_at=coalesce(first_rx_at,$2),last_rx_at=greatest(last_rx_at,$2),
        state=CASE WHEN state='registered' AND migration IS DISTINCT FROM 'testing' THEN 'probation' ELSE state END,
        next_check=CASE WHEN expires_at IS NULL AND first_rx_at IS NULL AND state='registered' AND migration IS DISTINCT FROM 'testing'
          THEN $2::timestamptz+interval '24 hours' ELSE next_check END WHERE node_id=$1`, [event.key,at]);
      if (first) timeToFirstRx.observe(Math.max(0,(event.receivedAt-record.registered_at.getTime())/1000));
      if (!trusted) await recordRx(client,event.key,accepted.packetId,at,config);
      else if (record.witness_at && at >= record.witness_at && await reserve(client,'signed',1,config.maxRows,now)) {
        const stored = await client.query(`INSERT INTO core.device_witnesses(network,packet_id,node_id,mqtt_username,received_at,source)
          VALUES ($5,$1,$2,$3,$4,'signed') ON CONFLICT DO NOTHING`, [Buffer.from(accepted.packetId,'hex'),event.key,record.mqtt_username,at,config.network]);
        if (!stored.rowCount) await client.query("UPDATE core.device_watermark SET stored=stored-1 WHERE source='signed'");
      }
    }
    return Boolean(trusted);
  });
  outcomes.inc({ operation: 'route', outcome: allow ? 'trusted' : 'private' });
  if (allow) await publish({ topic:accepted.topic,payload:accepted.payload,rx:accepted.rx,packetId:accepted.packetId });
  return allow;
}

// Snapshot only reliably attributed, active legacy grants after normal acceptance.
// Never stall legacy intake on the owner store or an unhealthy signed service.
export function legacyIndex(config: DeviceConfig) {
  let pending: Sighting[] = [];
  let lost: number | undefined;
  let flushing: Promise<void> | undefined;
  const observe = (item: Sighting) => {
    if (pending.length >= 2048) { lost = item.at; outcomes.inc({ operation: 'legacy', outcome: 'overflow' }); return; }
    pending.push(item);
  };
  let started=false;
  function flush(through: number, interruption?: number) {
    if (interruption) lost=Math.max(lost ?? 0,interruption);
    started=true;
    if (flushing) return flushing;
    const batch = pending;
    pending = [];
    const gap = lost;
    lost = undefined;
    flushing = transaction(async client => {
      await advance(client,'legacy',through,gap);
      if (!batch.length || !await reserve(client,'legacy',batch.length,config.maxRows,Math.max(through,...batch.map(v=>v.at)))) return;
      const rows = await client.query(`WITH input AS (
          SELECT * FROM unnest($1::text[],$2::text[],$3::timestamptz[]) AS i(node_id,hex,at)
        ), owners AS (
          SELECT n.node_id,min(n.mqtt_username) AS username,max(n.verified_at) AS since
          FROM core.owner_account_nodes n JOIN core.owner_accounts a USING(mqtt_username)
          WHERE n.node_id=ANY($1::text[]) AND n.revoked_at IS NULL AND a.is_active
          GROUP BY n.node_id HAVING count(*)=1 AND bool_and(coalesce(
            a.login_method='mqtt' AND n.publishing_method='password'
            AND n.verification_method IN ('operator-config','operator-database','device-signature'),false))
        )
        INSERT INTO core.device_witnesses(network,packet_id,node_id,mqtt_username,received_at)
          SELECT $4,decode(i.hex,'hex'),i.node_id,o.username,i.at FROM input i JOIN owners o USING(node_id)
          WHERE o.since<=i.at ON CONFLICT DO NOTHING`,
      [batch.map(v=>v.key),batch.map(v=>v.packetId),batch.map(v=>new Date(v.at)),config.network]);
      const stored = rows.rowCount ?? 0;
      if (stored < batch.length) await client.query("UPDATE core.device_watermark SET stored=stored-$1 WHERE source='legacy'", [batch.length-stored]);
      outcomes.inc({ operation: 'legacy', outcome: 'indexed' }, stored);
    }).catch(() => {
      if (batch.length || gap) lost = Math.max(lost ?? 0,gap ?? 0,through,...batch.map(v=>v.at));
      outcomes.inc({ operation: 'legacy', outcome: 'unavailable' });
    }).finally(() => { flushing = undefined; gauges.set({ measurement: 'legacy_queue' },pending.length); });
    return flushing;
  }
  return { observe, flush, get started() { return started; } };
}
