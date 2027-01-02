import type { IConnectPacket, IPublishPacket } from 'mqtt-packet';
import { topic } from '../src/device/wire.js';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { randomBytes, generateKeyPairSync, sign } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { TestContext } from 'node:test';
import pg from 'pg';
import { createDisposableDatabase } from '../src/db/fixtures/disposableDatabase.js';
import { audience, deviceConfig, origin } from '../src/device/config.js';

export const endpoint = process.env['TEST_OWNER_DATABASE_URL'];
export const skip = endpoint ? false : 'Requires a disposable loopback TEST_OWNER_DATABASE_URL';

export function identity() {
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  const key = publicKey.export({ format: 'der', type: 'spki' }).subarray(-32).toString('hex').toUpperCase();
  const signature = (text: string) => sign(null, Buffer.from(text), privateKey).toString('hex').toUpperCase();
  return { key, signature, prove: (digest: string) => signature('UKMesh MQTT enrollment v1:' + digest) };
}

export async function fixture(t: TestContext) {
  // CI supplies a target database name which may not exist yet.
  const admin = new URL(endpoint!);
  admin.pathname = '/postgres';
  const db = await createDisposableDatabase(t, admin.href, 'signed_device');
  const sql = new pg.Pool({ connectionString: db.url, max: 4 });
  db.addCleanup(() => sql.end());
  for (const file of ['owner-auth.sql', 'migrations/170_device_observers.sql', 'migrations/170_device_observers.sql']) {
    await sql.query(readFileSync(new URL('../src/db/' + file, import.meta.url), 'utf8'));
  }
  const production = deviceConfig().production;
  if (production) {
    const activate = readFileSync(new URL('../../scripts/device-production/activate-network.sql', import.meta.url), 'utf8');
    await sql.query(activate);
    await sql.query(activate);
  }
  const dir = mkdtempSync(join(tmpdir(), 'signed-device-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const brokerRequests: string[] = [];
  const inventory = createServer((req, res) => {
    brokerRequests.push(req.url ?? '');
    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      const allowed = req.url === '/username-available' && JSON.parse(body).username !== 'occupied';
      res.writeHead(allowed ? 204 : 409).end();
    });
  }).listen(0, '127.0.0.1');
  await once(inventory, 'listening');
  t.after(() => { inventory.close(); });
  const env = {
    DATABASE_URL: db.url, OWNER_DATABASE_URL: db.url, MESHCORE_HTTP_DATABASE_URL: db.url,
    MESHCORE_INGEST_DATABASE_URL: db.url, MESHCORE_WORKER_DATABASE_URL: db.url,
    MQTT_BROKER_URL: 'mqtt://127.0.0.1:1', MQTT_TOPIC_PREFIXES: 'meshcore,ukmesh,meshcore-test',
    OWNER_MQTT_USERNAME_MAP: '', OWNER_AUTHORIZATION_MODE: 'enforce',
    UKMESH_DEVICE_ORIGIN: origin, UKMESH_DEVICE_ENV: production ? 'production' : 'dev',
    UKMESH_DEVICE_MQTT: 'true', UKMESH_DEVICE_REGISTRATION: 'true', UKMESH_DEVICE_OPERATOR: 'true',
    UKMESH_DEVICE_PROMOTION: 'true', UKMESH_DEVICE_MIGRATION: 'true', UKMESH_DEVICE_STARTS_PER_HOUR: '100',
    MOSQUITTO_ACL_PATH: join(dir, 'acl'), OWNER_ACL_RELOAD_TOKEN: randomBytes(32).toString('hex'),
    OWNER_ACL_RELOAD_URL: 'http://127.0.0.1:' + (inventory.address() as { port: number }).port,
    MQTT_SELF_ENROLLMENT: 'false', OWNER_COOKIE_SECRET: randomBytes(32).toString('hex'),
  };
  Object.assign(process.env, env);
  writeFileSync(env.MOSQUITTO_ACL_PATH, 'user backend\ntopic readwrite public/#\n');
  const auth = await import('../src/owner/ownerAuth.js');
  db.addCleanup(() => auth.closeOwnerAuthDb());
  const claims = await import('../src/device/claims.js');
  const config = deviceConfig();
  async function register(name?: string) {
    const device = identity();
    const start = await claims.startClaim({ publicKey: device.key, operation: 'register', iata: 'LHR', handle: name }, null, config);
    const binding = { ...start, owner: null };
    await claims.proveClaim(binding, device.prove(start.digest), config);
    const credentials = await claims.deliverCredentials(binding);
    await claims.activateClaim(binding, device.key, config);
    return { ...device, ...credentials, binding };
  }
  return { sql, auth, claims, config, register, brokerRequests, addCleanup: db.addCleanup };
}

export function login(device: ReturnType<typeof identity>, seconds = Math.floor(Date.now()/1000), overrides = {}) {
  const header = Buffer.from('{"alg":"Ed25519","typ":"JWT"}').toString('base64url');
  const claims = { publicKey: device.key, aud: audience, iat: seconds, exp: seconds+3600, ...overrides };
  const signed = header+'.'+Buffer.from(JSON.stringify(claims)).toString('base64url');
  return signed+'.'+device.signature(signed);
}
export const statusPayload = (key: string, status='online', now=Date.now()) => JSON.stringify({
  status,repeat:true,origin:'Test node',origin_id:key,model:'Heltec V4',firmware_version:'0.3.1+e2776a2d',
  radio:'869.618,62.500,8,8',client_version:'MCRS MQTT',timestamp:new Date(now).toISOString().replace(/\.\d{3}/,''),
  stats:{battery_mv:null,noise_floor:null,uptime_secs:100,uptime_ms:100000},
});
export function connectFrame(device: ReturnType<typeof identity>, seconds = Math.floor(Date.now()/1000)): IConnectPacket {
  return { cmd:'connect',clientId:'mcrs-'+device.key.slice(0,6).toLowerCase()+'-1',protocolVersion:4,
    protocolId:'MQTT',clean:true,keepalive:60,username:'v1_'+device.key,password:Buffer.from(login(device,seconds)),
    will: { topic: topic('LHR',device.key,'status'),qos:0,retain:true,payload:statusPayload(device.key,'offline') } };
}
export function publishFrame(key: string, overrides = {}): IPublishPacket {
  return { cmd:'publish',qos:0,retain:false,dup:false,topic:topic('LHR',key,'packets'),
    payload:JSON.stringify({ type:'PACKET',origin:'Test node',origin_id:key,raw:'0D00DEADBEEF',direction:'rx',RSSI:'-92',SNR:'2.25',...overrides }) };
}
