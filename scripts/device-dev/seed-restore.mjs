// Called only from the isolated owner layout test. The generated password
// exists for this process only. The archive contains a salted verifier and
// no session capable of delivering another copy.
import assert from 'node:assert/strict';
import pg from 'pg';
import { newPortalPassword, verifyPortalPassword } from './dist/device/password.js';

const url = new URL(process.env.OWNER_DATABASE_URL);
assert.ok(url.hostname==='localhost' && url.username==='meshcore_owner'
  && ['/separate','/consolidated'].includes(url.pathname));
const client = new pg.Client({connectionString:url.href});
await client.connect();
try {
  const {password,verifier} = await newPortalPassword();
  assert.equal(await verifyPortalPassword(password,verifier),true);
  await client.query("INSERT INTO core.owner_accounts(mqtt_username,login_method,portal_verifier) VALUES ('restore-signed','argon2id',$1)",[verifier]);
  await client.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verified_at,verification_method,publishing_method)
    VALUES ('restore-signed',repeat('D',64),now(),'usb-proof','device');
    INSERT INTO core.device_observers(node_id,mqtt_username,iata,state,activated_at,first_rx_at,next_check)
      VALUES (repeat('D',64),'restore-signed','LHR','probation',now(),now(),now()+interval '24 hours');
    INSERT INTO core.device_receipts(network,packet_id,node_id,received_at)
      VALUES ('test',decode(repeat('ab',32),'hex'),repeat('D',64),now());
    INSERT INTO core.device_watermark(source,complete_through,stored) VALUES ('signed',now(),1);
    INSERT INTO core.device_audit(id,node_id,actor,action,new_state,reason)
      VALUES (gen_random_uuid(),repeat('D',64),'fixture','extend','probation','Isolated restore exercise');`);
} finally { await client.end(); }
