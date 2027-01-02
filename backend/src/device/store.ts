import type { PoolClient } from 'pg';
import { withEnrollmentTransaction } from '../owner/ownerAuth.js';
import { DeviceError, network } from './config.js';

// Provisioning binds each store to one network. Check before starting signed
// services, even if a deployment points at a valid but mismatched owner DB.
export async function checkDeviceStore(client: PoolClient) {
  const result = await client.query(`SELECT 1 FROM pg_constraint
    WHERE conrelid='core.device_receipts'::regclass AND convalidated AND conname=$1`,
  [network === 'ukmesh' ? 'device_receipts_ukmesh' : 'device_receipts_network_check']);
  if (!result.rowCount) throw new DeviceError('store_network',503);
}

export const requireDeviceStore = () => withEnrollmentTransaction(checkDeviceStore);
