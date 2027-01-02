import pg from 'pg';
import { databaseUrlForRole } from '../platform/config/database.js';
import { PACKET_STORE_MODES, runPacketStore, type PacketStoreMode } from '../db/packetStore.js';
import { assertLocalDatabaseUrl } from './sampleData.js';

const [action = 'plan', ...args] = process.argv.slice(2);
if (!PACKET_STORE_MODES.some(m => m === action)) throw new Error('Expected ' + PACKET_STORE_MODES.join(', '));
const mode = action as PacketStoreMode;
const values = new Map<string,string>();
for (const arg of args) {
  const [key,value,...rest] = arg.split('=');
  if (!key || values.has(key) || rest.length || !(
    (mode === 'backfill' && ((['--max-windows','--from'].includes(key) && value) || (arg === '--recheck')))
    || (mode === 'cutover' && key === '--backup-id' && value)
    || (key === '--approve' && value)
  )) throw new Error('Invalid or repeated packet store option');
  values.set(key,value ?? 'true');
}
if (mode !== 'plan' && mode !== 'verify' && values.get('--approve') !== 'packet-store-' + mode) {
  throw new Error('--approve=packet-store-' + mode + ' required');
}
const connectionString = databaseUrlForRole('migrate') ?? '';
assertLocalDatabaseUrl(connectionString);
const client = new pg.Client({ connectionString, application_name:'ukmesh-packet-store', connectionTimeoutMillis:5000 });
try {
  await client.connect();
  const result = await runPacketStore(client, {
    mode, maxWindows: Number(values.get('--max-windows') ?? 1), recheck: values.has('--recheck'),
    backupId: values.get('--backup-id'),
    from: values.has('--from') ? new Date(values.get('--from')!) : undefined,
    progress: (start,count) => console.error(`[storage] checked ${start.toISOString()} ${count}`),
  });
  console.log(JSON.stringify(result));
} catch (error) {
  if (error instanceof pg.DatabaseError) {
    console.error('[storage] database error', error.code, error.message);
  } else console.error('[storage]', error instanceof Error ? error.message : 'failed');
  process.exitCode = 1;
} finally {
  await client.end();
}
