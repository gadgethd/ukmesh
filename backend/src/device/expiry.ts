import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';
import { forgetActivity } from './evidence.js';
import { outcomes } from './metrics.js';

type Expired = { node_id: string; mqtt_username: string };

// Deadline checks on reads, leases and ingestion are independent of this sweep.
// The same lock as proof serializes re-registration and removal. Only a new
// USB grant with a persisted deadline can ever enter the deletion set.
export async function expireTemporaryObservers(): Promise<Expired[]> {
  const expired = await transaction(async client => {
    const due = await client.query(`SELECT 1 FROM core.device_observers
      WHERE expires_at<=now() LIMIT 1`);
    if (!due.rowCount) return [];
    await client.query("SELECT pg_advisory_xact_lock(hashtext('mqtt-enrollment-proofs'))");
    await client.query('LOCK TABLE core.owner_account_nodes IN SHARE ROW EXCLUSIVE MODE');
    const { rows } = await client.query<Expired>(`SELECT d.node_id,d.mqtt_username
      FROM core.device_observers d JOIN core.owner_account_nodes n USING(mqtt_username,node_id)
      WHERE d.expires_at<=clock_timestamp() AND d.migration IS NULL AND d.previous_method IS NULL
        AND n.verification_method='usb-proof' AND n.publishing_method IN ('none','device')
      ORDER BY d.expires_at LIMIT 64 FOR UPDATE OF d,n`);
    if (!rows.length) return [];
    const keys = rows.map(row => row.node_id);
    // Clearing the lease also sends the existing after-commit disconnect signal.
    await client.query(`UPDATE core.device_observers SET session_id=NULL,session_until=NULL
      WHERE node_id=ANY($1) AND session_id IS NOT NULL`,[keys]);
    const receipts = await client.query('DELETE FROM core.device_receipts WHERE node_id=ANY($1)',[keys]);
    const sightings = await client.query("DELETE FROM core.device_witnesses WHERE source='signed' AND node_id=ANY($1)",[keys]);
    await client.query(`UPDATE core.device_watermark SET stored=greatest(0,stored-$1) WHERE source='signed'`,
      [(receipts.rowCount ?? 0) + (sightings.rowCount ?? 0)]);
    await client.query('DELETE FROM core.device_incidents WHERE node_id=ANY($1)',[keys]);
    await client.query('DELETE FROM core.device_windows WHERE node_id=ANY($1)',[keys]);
    await client.query('DELETE FROM core.device_audit WHERE node_id=ANY($1)',[keys]);
    await client.query('DELETE FROM core.device_claims WHERE node_id=ANY($1)',[keys]);
    await client.query("DELETE FROM core.owner_grant_audit WHERE source='usb-proof' AND node_id=ANY($1)",[keys]);
    await client.query('DELETE FROM core.device_observers WHERE node_id=ANY($1)',[keys]);
    await client.query(`DELETE FROM core.owner_account_nodes
      WHERE node_id=ANY($1) AND verification_method='usb-proof' AND publishing_method IN ('none','device')`,[keys]);
    for (const username of [...new Set(rows.map(row=>row.mqtt_username))].sort()) {
      await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', ['owner-session:'+username]);
      // Never remove an existing account. A temporary account remains usable
      // until its last grant expires, even when grants were added an hour apart.
      const removed = await client.query(`DELETE FROM core.owner_accounts a
        WHERE a.mqtt_username=$1 AND a.temporary_id IS NOT NULL AND a.login_method='argon2id'
        AND NOT EXISTS (SELECT FROM core.owner_account_nodes n WHERE n.mqtt_username=a.mqtt_username)`,[username]);
      if (removed.rowCount) {
        await client.query('DELETE FROM owner_sessions WHERE mqtt_username=$1',[username]);
        await client.query('DELETE FROM core.device_claims WHERE mqtt_username=$1',[username]);
      }
    }
    return rows;
  });
  for (const row of expired) forgetActivity(row.node_id);
  if (expired.length) outcomes.inc({ operation:'expiry',outcome:'removed' },expired.length);
  return expired;
}

// Run independently of broker health, approval workers and incoming requests.
// A restart catches up immediately, including when registration is disabled.
export function startExpiry(invalidate: (username:string)=>void, sweepTrials: boolean) {
  let running=false;
  let lastMaintenance=0;
  async function sweep() {
    if (running) return;
    running=true;
    try {
      const rows=sweepTrials ? await expireTemporaryObservers() : [];
      for (const username of new Set(rows.map(row=>row.mqtt_username))) invalidate(username);
      if (Date.now()-lastMaintenance>=60_000) {
        await transaction(async client=>{
          await client.query("DELETE FROM core.device_registration_limits WHERE registered_at<=now()-interval '24 hours'");
          await client.query("DELETE FROM core.device_claims WHERE expires_at<=now()");
          await client.query("DELETE FROM core.device_tokens WHERE expires_at<=now()");
        });
        lastMaintenance=Date.now();
      }
    } catch { outcomes.inc({ operation:'expiry',outcome:'error' }); }
    finally { running=false; }
  }
  const timer=setInterval(()=>void sweep(),1000);
  timer.unref();
  void sweep();
  return ()=>clearInterval(timer);
}
