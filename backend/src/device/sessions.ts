import { randomUUID } from 'node:crypto';
import type { IConnectPacket } from 'mqtt-packet';
import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';
import { DeviceError, type DeviceConfig } from './config.js';
import { verifyConnect, verifyWill } from './wire.js';

export type Lease = { id: string; key: string; iata: string; owner: string; expiresAt?: number };
export const authorizedDevice = `a.is_active AND n.revoked_at IS NULL AND n.verified_at IS NOT NULL
  AND (d.expires_at IS NULL OR d.expires_at>clock_timestamp())
  AND d.activated_at IS NOT NULL AND d.state NOT IN ('revoked','quarantined')
  AND ((n.publishing_method='device' AND n.verification_method='usb-proof' AND (d.migration IS NULL OR d.migration='signed'))
    OR (d.migration='testing' AND n.publishing_method='password'))`;

export async function admit(packet: IConnectPacket, config: DeviceConfig, now = Date.now()): Promise<Lease> {
  if (!config.transport) throw new DeviceError('disabled');
  const { key, digest, until } = await verifyConnect(packet, now);
  return transaction(async client => {
    const row = (await client.query(`SELECT d.mqtt_username,d.iata,d.migration,d.expires_at,d.session_until>now() AS busy
      FROM core.device_observers d JOIN core.owner_account_nodes n USING(node_id,mqtt_username)
      JOIN core.owner_accounts a USING(mqtt_username) WHERE d.node_id=$1 AND ${authorizedDevice} FOR UPDATE OF d`,
    [key])).rows[0];
    if (!row || (row.migration === 'testing' && !config.migration)) throw new DeviceError('unknown');
    verifyWill(packet, key, row.iata, now);
    const consumed = await client.query(`INSERT INTO core.device_tokens(digest,expires_at) VALUES ($1,$2)
      ON CONFLICT DO NOTHING`, [digest, until]);
    if (!consumed.rowCount) throw new DeviceError('replay');
    if (row.busy) throw new DeviceError('already_connected');
    const id = randomUUID();
    await client.query(`UPDATE core.device_observers SET session_id=$2,session_until=clock_timestamp()+interval '15 seconds',
      last_sequence=0, authenticated_at=clock_timestamp() WHERE node_id=$1`, [key, id]);
    return { id, key, iata: row.iata, owner: row.mqtt_username,
      ...(row.expires_at ? { expiresAt: row.expires_at.getTime() } : {}) };
  });
}

export async function refresh(lease: Lease) {
  const active = await transaction(client => client.query(`UPDATE core.device_observers d
    SET session_until=clock_timestamp()+interval '15 seconds' FROM core.owner_account_nodes n
    JOIN core.owner_accounts a USING(mqtt_username) WHERE d.node_id=n.node_id AND d.mqtt_username=n.mqtt_username
    AND d.node_id=$1 AND d.session_id=$2 AND d.session_until>clock_timestamp() AND d.iata=$3 AND ${authorizedDevice}`,
  [lease.key, lease.id, lease.iata]));
  if (!active.rowCount) throw new DeviceError('revoked');
}

export async function disconnect(lease: Lease) {
  await transaction(client => client.query(`UPDATE core.device_observers SET session_id=NULL,session_until=NULL
    WHERE node_id=$1 AND session_id=$2`, [lease.key, lease.id]));
}

// Fixed windows, bounded entries. IP is a throttle only and is never persisted.
export class Budget {
  private entries = new Map<string, { count: number; end: number }>();
  constructor(private readonly capacity: number, private readonly ms = 60_000) {}
  take(id: string, max: number, now = Date.now()) {
    const entry = this.entries.get(id);
    if (entry && entry.end > now) {
      if (++entry.count > max) throw new DeviceError('rate');
      return;
    }
    if (this.entries.size >= this.capacity) {
      for (const [key, value] of this.entries) if (value.end <= now) this.entries.delete(key);
      if (this.entries.size >= this.capacity) throw new DeviceError('capacity');
    }
    this.entries.set(id, { count: 1, end: now + this.ms });
  }
}
