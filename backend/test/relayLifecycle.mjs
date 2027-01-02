// Real isolated proxy -> compiled gateway -> private Mosquitto. The only
// service restarted here is created under a new random Compose project.
import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { BlockList, isIPv4 } from 'node:net';
import { execFileSync } from 'node:child_process';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as pause } from 'node:timers/promises';
import { WebSocket } from 'ws';
import mqttPacket from 'mqtt-packet';
import { connectFrame, identity } from './deviceFixture.ts';

const root=fileURLToPath(new URL('../../',import.meta.url));
// The CA exists only in the test's private directory. Only the leaf key
// and certificates are mounted in Nginx. Nothing enters a host trust store.
async function testCertificates(dir) {
  const tls=join(dir,'tls');
  await mkdir(tls,{mode:0o700});
  const run=(...args)=>execFileSync('openssl',args,{cwd:dir,stdio:'pipe',timeout:10_000,
    env:{PATH:process.env.PATH,HOME:dir}});
  const key=['-newkey','ec','-pkeyopt','ec_paramgen_curve:prime256v1','-nodes'];
  run('req','-new','-x509',...key,'-keyout','local.key','-out','local.pem','-days','2',
    '-subj','/CN=UK Mesh loopback test CA','-addext','basicConstraints=critical,CA:TRUE',
    '-addext','keyUsage=critical,keyCertSign');
  run('req','-new',...key,'-keyout','tls/leaf.key','-out','server.csr','-subj','/CN=Isolated proxy fixture');
  await writeFile(join(dir,'leaf.conf'),'basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:dev.ukmesh.com\n');
  for(const [name,days,serial] of [['valid','1','2'],['expired','-1','3']]){
    run('x509','-req','-in','server.csr','-CA','local.pem','-CAkey','local.key','-set_serial',serial,
      '-days',days,'-extfile','leaf.conf','-out','tls/'+name+'.pem');
  }
  return readFile(join(dir,'local.pem'));
}
function testEdge(port,cert) {
  return `server {
    listen ${port} ssl;
    ssl_certificate /run/test-tls/${cert}.pem;
    ssl_certificate_key /run/test-tls/leaf.key;
    access_log off;
    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header Host $host;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $enrollment_upgrade;
        proxy_read_timeout 105s;
    }
}
`;
}
async function until(ready) {
  const limit=Date.now()+20_000;
  while (!await ready()) {
    if(Date.now()>limit)throw Error('Disposable service readiness timed out');
    await pause(300);
  }
}
// Never ask the disposable fixture to claim the deployed proxy's /29.
// Select a distinct private range, including when DEV is already running.
function fixtureEdge() {
  const docker=(...args)=>execFileSync('docker',['--host','unix:///var/run/docker.sock','network',...args],
    {encoding:'utf8',timeout:10_000,stdio:'pipe'}).trim();
  const networks=docker('ls','--quiet').split(/\s+/);
  const ranges=docker('inspect','--format','{{range .IPAM.Config}}{{.Subnet}} {{end}}',...networks);
  const occupied=new BlockList();
  for (const cidr of ranges.split(/\s+/)) {
    const [ip,length]=cidr.split('/');
    if (isIPv4(ip)) occupied.addSubnet(ip,Number(length));
  }
  for (let start=8;start<256;start+=8) {
    const address=n=>'172.31.246.'+(start+n);
    if (Array.from({length:8},(_,n)=>occupied.check(address(n))).some(Boolean)) continue;
    return {DEVICE_EDGE_SUBNET:address(0)+'/29',DEVICE_SITE_IP:address(2)};
  }
  throw new Error('No isolated proxy test subnet available');
}

test('DEV overlay, verified WSS, admission expiry, real broker restart, fresh token and live revocation',{timeout:150_000},async t=>{
  const image=process.env.DEVICE_BACKEND_IMAGE;
  assert.ok(image,'Supply a local compiled DEV backend image in DEVICE_BACKEND_IMAGE');
  const edge=fixtureEdge();
  const dir=await mkdtemp(join(tmpdir(),'ukmesh-proxy-'));
  const name='guided-rehearsal-'+randomUUID().slice(0,12);
  const env={...edge,PATH:process.env.PATH,HOME:process.env.HOME,UKMESH_DEVICE_MQTT:'true',
    DEVICE_STATE:dir,DEVICE_SOURCE:root,DEVICE_SITE:join(root,'frontend/glass/guided-dist'),
    DEVICE_RELOADER_IMAGE:'unused-inventory-fixture',DEVICE_BACKEND_IMAGE:image};
  const compose=(args,input)=>execFileSync('docker',['--host','unix:///var/run/docker.sock','compose',
    '--env-file','/dev/null','-p',name,'--profile','signed','-f',join(dir,'base.yml'),'-f',
    join(root,'scripts/device-dev/compose.yml'),...args],{input,encoding:'utf8',env,timeout:30_000,
    stdio:['pipe','pipe','pipe']}).trim();
  t.after(async()=>{
    try{compose(['down','--volumes'])}
    finally{await rm(dir,{recursive:true,force:true})}
  });
  await writeFile(join(dir,'base.yml'),`services:
  db:
    image: postgres:16-bookworm@sha256:a49f7438ba03589f9b1ca062f2da82e899b48ea1dc50d2449fa09a70be83ebca
    environment: {POSTGRES_HOST_AUTH_METHOD: trust, POSTGRES_DB: owner_test}
    tmpfs: [/var/lib/postgresql/data]
  site:
    image: nginx:1.27-alpine@sha256:65645c7bb6a0661892a8b03b89d0743208a18dd2f3f17a54ef4b76fb8e2f2a10
    ports: ["127.0.0.1::8080", "127.0.0.1::8443", "127.0.0.1::8444"]
    volumes: ["${dir}/tls:/run/test-tls:ro"]
    networks: {default: {}}
networks:
  default: {internal: false}
`);
  const ca=await testCertificates(dir);
  await writeFile(join(dir,'site.conf'),`map $http_upgrade $enrollment_upgrade { default upgrade; '' close; }
map $remote_addr $dev_site_client_ip { default $remote_addr; }
${testEdge(8443,'valid')}
${testEdge(8444,'expired')}
server {
    listen 8080;
    resolver 127.0.0.11 valid=1s ipv6=off;
    location /api/ { return 404; }
    location = /mqtt { return 204; }
    location / { return 404; }
}
`);
  await writeFile(join(dir,'owner.env'),'OWNER_DATABASE_URL=postgresql://meshcore_owner@db/owner_test\n',{mode:0o600});
  execFileSync(process.execPath,[join(root,'scripts/device-dev/stage-proxy.mjs'),join(dir,'site.conf'),join(dir,'nginx.conf')]);
  execFileSync(process.execPath,[join(root,'scripts/device-dev/secrets.mjs'),join(dir,'relay')]);
  const up=services=>compose(['up','--pull','never','--no-deps','-d',...services]);
  const sql=query=>compose(['exec','-T','db','psql','-qXAt','-v','ON_ERROR_STOP=1','-U','postgres','-d','owner_test'],query);
  up(['db','device-broker','site']);
  await until(()=>{try{return sql('SELECT 1;')==='1'}catch{return false}});
  const device=identity();
  const scripts=await Promise.all(['backend/src/db/owner-auth.sql','backend/src/db/migrations/170_device_observers.sql',
    'scripts/lib/restore-owner-grants.sql'].map(path=>readFile(join(root,path),'utf8')));
  sql(`CREATE ROLE meshcore_owner LOGIN;
    ${scripts.join('\n')}
    SET ROLE meshcore_owner;
    INSERT INTO core.owner_accounts(mqtt_username,login_method) VALUES('rehearsal','argon2id');
    INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verification_method,verified_at,publishing_method)
      VALUES ('rehearsal','${device.key}','usb-proof',now(),'device');
    INSERT INTO core.device_observers(node_id,mqtt_username,iata,activated_at)
      VALUES ('${device.key}','rehearsal','LHR',now());`);
  up(['device-gateway']);
  const portAt=port=>{
    const address=compose(['port','site',String(port)]);
    assert.match(address,/^127\.0\.0\.1:\d+$/);
    return address;
  };
  const http='http://'+portAt(8080);
  const wss=portAt(8443),expired=portAt(8444);
  const open=async({address=wss,servername='dev.ukmesh.com',trusted=ca}={})=>{
    // Literal loopback transport, explicit SNI and certificate verification.
    const socket=new WebSocket('wss://'+address+'/mqtt-device','mqtt',{
      headers:{Host:'dev.ukmesh.com'},handshakeTimeout:2500,servername,ca:trusted,rejectUnauthorized:true,
    });
    await once(socket,'open');
    return socket;
  };
  const ready=()=>until(async()=>{try{const ws=await open();ws.close();return true}catch{return false}});
  await ready();
  assert.equal((await fetch(http+'/mqtt')).status,204);
  assert.equal((await fetch(http+'/mqtt-device')).status,404);
  assert.equal((await fetch(http+'/api/operator/observer-verification')).status,404);
  for (const path of ['owner/packet-sharing','owner/live','owner/live-last-hop','owner/observers/sample/verification','device-enrollment/options']) {
    assert.equal((await fetch(http+'/api/'+path+'?nodeId=private-test-marker')).status,404);
  }
  assert.equal((await fetch(http+'/api/test-log-control')).status,404);
  await until(()=>compose(['logs','--no-color','site']).includes('/api/test-log-control'));
  assert.equal(compose(['logs','--no-color','site']).includes('private-test-marker'),false);
  let framesSent=0;
  async function connect(frame,expected=true,endpoint){
    const ws=await open(endpoint);
    const result=once(ws,expected?'message':'close',{signal:AbortSignal.timeout(5000)});
    framesSent++;
    ws.send(mqttPacket.generate(frame));
    if(expected)assert.deepEqual((await result)[0],Buffer.from([0x20,2,0,0]));
    else assert.equal((await result)[0],1008);
    return ws;
  }
  for(const [endpoint,code] of [
    [{servername:'wrong.invalid'},'ERR_TLS_CERT_ALTNAME_INVALID'],
    [{address:expired},'CERT_HAS_EXPIRED'],
    [{trusted:[]},'UNABLE_TO_VERIFY_LEAF_SIGNATURE'],
  ]) {
    await assert.rejects(connect(connectFrame(device),true,endpoint),{code});
  }
  assert.equal(framesSent,0);
  assert.equal(sql('SELECT count(*) FROM core.device_tokens;'),'0');
  t.diagnostic('Loopback WSS rejected hostname, expiry and trust failures before any MQTT CONNECT frame.');
  // Token expires in one second. Exercise the real heartbeat past the
  // entire 60-second skew allowance, without an artificial clock jump.
  const nearExpiry=connectFrame(device,Math.floor(Date.now()/1000)-3599);
  const first=await connect(nearExpiry);
  for(const interval of [22,22,21]){
    await pause(interval*1000);
    const event=once(first,'message',{signal:AbortSignal.timeout(3000)});
    first.send(mqttPacket.generate({cmd:'pingreq'}));
    assert.deepEqual((await event)[0],Buffer.from([0xd0,0]));
  }
  assert.equal(sql('SELECT session_until>now() FROM core.device_observers;'),'t');
  const lost=once(first,'close',{signal:AbortSignal.timeout(15_000)});
  compose(['restart','--timeout','4','device-broker']);
  await lost;
  await ready();
  await until(()=>sql('SELECT session_id IS NULL FROM core.device_observers;')==='t');
  await connect(nearExpiry,false);
  const fresh=connectFrame(device);
  const second=await connect(fresh);
  await connect(fresh,false);
  assert.equal(second.readyState,WebSocket.OPEN);
  const revoked=once(second,'close',{signal:AbortSignal.timeout(3000)});
  sql("UPDATE core.owner_account_nodes SET revoked_at=clock_timestamp();");
  await revoked;
  assert.equal(sql("SELECT state FROM core.device_observers;"),'revoked');
  await connect(connectFrame(device,Math.floor(Date.now()/1000)+1),false);
  assert.equal((await fetch(http+'/mqtt')).status,204);
});
