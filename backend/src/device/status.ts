import type { PoolClient } from 'pg';
import { readClaim, type Binding } from './claims.js';
import { DeviceError, network } from './config.js';
import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';

async function observer(client: PoolClient, key: string, username: string) {
  const row = (await client.query(`SELECT d.state,d.iata,d.migration,n.publishing_method,d.registered_at,d.activated_at,d.expires_at,
      d.authenticated_at,d.last_status_at,d.first_rx_at,d.last_rx_at,d.next_check,d.trusted_at,
      coalesce(d.session_id IS NOT NULL AND d.session_until>clock_timestamp(),false) AS connected
    FROM core.device_observers d JOIN core.owner_account_nodes n USING(node_id,mqtt_username)
    JOIN core.owner_accounts a USING(mqtt_username)
    WHERE d.node_id=$1 AND d.mqtt_username=$2 AND (d.expires_at IS NULL OR d.expires_at>clock_timestamp()) AND n.verified_at IS NOT NULL AND n.revoked_at IS NULL AND a.is_active`,
  [key, username])).rows[0];
  if (!row) throw new DeviceError('not_found', 404);
  return row;
}

export async function claimStatus(binding: Binding) {
  return transaction(async client => {
    const claim = await readClaim(client, binding, false);
    const result = { proved: !!claim.proved_at, credentials: !!claim.proved_at && !claim.additional && !claim.delivered_at,
      configured: !!claim.configured_at, username: claim.mqtt_username };
    if (!claim.proved_at || claim.operation === 'link') return result;
    const row = await observer(client, claim.node_id, claim.mqtt_username);
    const since = claim.configured_at;
    const current = !!since && row.activated_at?.getTime() === since.getTime();
    return { ...result, state: row.state, ...(row.expires_at ? { expiresAt:row.expires_at } : {}),
      authenticated: current && !!row.authenticated_at && row.authenticated_at >= since!,
      connected: current && row.connected,
      status: current && !!row.last_status_at && row.last_status_at >= since!,
      received: current && !!row.last_rx_at && row.last_rx_at >= since! };
  });
}

export async function ownerVerification(key: string, username: string) {
  return transaction(async client => {
    const row = await observer(client, key, username);
    const stats = (await client.query(`SELECT count(DISTINCT packet_id)::int AS total FROM core.device_receipts
      WHERE node_id=$1 AND network=$3 AND received_at>=$2 AND received_at>=now()-interval '7 days'`, [key,row.first_rx_at,network])).rows[0];
    const previous = (await client.query(`SELECT outcome, end_at FROM core.device_windows WHERE node_id=$1 AND end_at>$2
      ORDER BY end_at DESC LIMIT 1`, [key,row.first_rx_at])).rows[0];
    // This allowlist deliberately excludes flags, the witness graph and policy details.
    return { state: row.state, iata: row.iata, method: row.publishing_method, migration: row.migration,
      registeredAt: row.registered_at, expiresAt: row.expires_at, activatedAt: row.activated_at, authenticatedAt: row.authenticated_at,
      connected: row.connected, lastStatusAt: row.last_status_at, firstRxAt: row.first_rx_at, lastRxAt: row.last_rx_at,
      nextCheck: row.next_check, trustedAt: row.trusted_at, distinctReceptions: stats.total,
      extended: previous?.outcome === 'extended' || previous?.outcome === 'review', assessedThrough: previous?.end_at ?? null };
  });
}

// Keep canonical dashboard grouping while making each verified USB identity
// individually addressable. Never infer permission from a matching display name.
export async function ownerDeviceAccess(username: string) {
  return transaction(async client => {
    const result = await client.query<{login_method:string; keys:string[]; names:Record<string,string>|null}>(`SELECT a.login_method,
        jsonb_object_agg(d.node_id,n.setup_name) FILTER (WHERE d.node_id IS NOT NULL AND n.setup_name IS NOT NULL
          AND d.migration IS DISTINCT FROM 'rollback') AS names,
        coalesce(array_agg(d.node_id ORDER BY d.node_id) FILTER (WHERE d.node_id IS NOT NULL AND d.migration IS DISTINCT FROM 'rollback'), ARRAY[]::text[]) AS keys
      FROM core.owner_accounts a
      LEFT JOIN core.owner_account_nodes n ON n.mqtt_username=a.mqtt_username AND n.verified_at IS NOT NULL AND n.revoked_at IS NULL
      LEFT JOIN core.device_observers d ON d.node_id=n.node_id AND d.mqtt_username=a.mqtt_username
        AND (d.expires_at IS NULL OR d.expires_at>clock_timestamp())
      WHERE a.mqtt_username=$1 AND a.is_active GROUP BY a.login_method`,[username]);
    return { setupNames: result.rows[0]?.names ?? {}, portalOnly: result.rows[0]?.login_method !== 'mqtt', signedKeys: result.rows[0]?.keys ?? [] };
  });
}
