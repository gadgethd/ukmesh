// Cross-package acceptance test. The browser origin is virtual, every request
// is intercepted and the only sockets are disposable loopback fixtures.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';
import test from 'node:test';
import express from 'express';
import { rateLimit } from 'express-rate-limit';
import mqttPacket from 'mqtt-packet';
import pg from 'pg';
import { WebSocket } from 'ws';
import { createDisposableDatabase } from '../src/db/fixtures/disposableDatabase.ts';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../src/db/fixtures/baseSchema.ts';
import { fileURLToPath } from 'node:url';
const publicAssets=fileURLToPath(new URL('../../frontend/dist/',import.meta.url));
import { origin } from '../src/device/config.ts';
import { topic } from '../src/device/wire.ts';
import { connectFrame, fixture, identity, publishFrame, statusPayload } from './deviceFixture.ts';
import { launch, openPage, expect } from '../../frontend/test/guidedFixture.mjs';

async function mainStore(t) {
  const database=await createDisposableDatabase(t,process.env.TEST_DATABASE_URL,'guided_public');
  Object.assign(process.env,{
    DATABASE_URL:database.url,MESHCORE_HTTP_DATABASE_URL:database.url,
    MESHCORE_INGEST_DATABASE_URL:database.url,MESHCORE_WORKER_DATABASE_URL:database.url,
    MQTT_INGEST_MODE:'durable',REDIS_URL:process.env.TEST_REDIS_URL,
  });
  const store=new pg.Pool({connectionString:database.url,options:POST_MOVE_SEARCH_PATH});
  database.addCleanup(()=>store.end());
  await bootstrapBaseSchemaFixture(store);
  const {closeDb}=await import('../src/db/runtime.ts');
  database.addCleanup(closeDb);
  const {initializePacketPersistence}=await import('../src/db/packetPersistence.ts');
  initializePacketPersistence();
  return store;
}

// Compare every ordinary table in the new main database, including rows
// updated in place. Exclude PostgreSQL and Timescale internals. No observed
// row, packet contents or user credentials leave the disposable database.
async function mainSnapshot(store) {
  const tables=await store.query(`SELECT format('%I.%I',n.nspname,c.relname) AS relation
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname IN ('core','mesh','analytics','archive','ops','public')
      AND c.relkind IN ('r','p') AND NOT c.relispartition ORDER BY 1`);
  const snapshot={};
  for(const {relation} of tables.rows) {
    const stats=await store.query(`SELECT count(*) AS rows,
      sum(hashtextextended(to_jsonb(t)::text,0))::text AS fingerprint FROM ${relation} AS t`);
    snapshot[relation]=stats.rows[0];
  }
  assert.ok(snapshot['mesh.packets']&&snapshot['core.nodes']&&snapshot['mesh.packet_forwarding_outbox']);
  return snapshot;
}

async function ownerApi(auth,store,addCleanup) {
  const access=await import('../src/owner/ownerAccess.ts');
  const {registerOwnerRoutes}=await import('../src/api/routes/owner.ts');
  const {createOwnerSessionGuard}=await import('../src/api/ownerSessionGuard.ts');
  const {getOwnerSession,encryptOwnerSession,isSecureRequest}=await import('../src/owner/ownerSession.ts');
  const {createBackendSiteRoutes}=await import('../src/backend-site/routes.ts');
  const ownerCookieName='meshcore_owner_session';
  const guard={ownerCookieName,getOwnerSession:req=>getOwnerSession(req,ownerCookieName),
    getOwnerCredentialGeneration:access.getOwnerCredentialGeneration,isOwnerSessionActive:auth.isOwnerSessionActive,
    touchOwnerSession:auth.touchOwnerSession,resolveOwnerNodeIds:access.resolveOwnerNodeIds};
  const router=express.Router();
  const query=store.query.bind(store);
  const service=registerOwnerRoutes(router,{
    ...guard,requireOwnerSession:createOwnerSessionGuard(guard),ownerLiveCache:new Map(),ownerLiveCacheTtlMs:60_000,
    ownerDashboardCacheTtlMs:60_000,ownerLastHopCacheTtlMs:60_000,ownerSessionTtlMs:600_000,
    mqttUsernameMaxLen:128,mqttPasswordMaxLen:128,ownerLoginLimiter:rateLimit({limit:10}),ownerLoginUsernameLimiter:rateLimit({limit:10}),
    hasControlChars:value=>/[\u0000-\u001F\u007F]/.test(value),
    verifyMqttCredentials:access.verifyMqttCredentials,autoLinkOwnerNodeIds:access.autoLinkOwnerNodeIds,
    buildOwnerDashboard:access.buildOwnerDashboard,invalidateOwnerNodeIdCache:access.invalidateOwnerNodeIdCache,
    encryptOwnerSession,isSecureRequest,createOwnerSession:auth.createOwnerSession,revokeOwnerSession:auth.revokeOwnerSession,
    revokeOwnerSessionsForUsername:auth.revokeOwnerSessionsForUsername,revokeOwnerGrant:auth.revokeOwnerGrant,query,
  });
  const token=process.env.OPERATOR_SITE_TOKEN=randomUUID();
  const server=express().set('trust proxy','loopback').use(express.json()).use('/api',router)
    .use(createBackendSiteRoutes({query})).listen(0,'127.0.0.1');
  await once(server,'listening');
  addCleanup(async()=>{
    service.close();server.closeAllConnections();server.close();
    await access.closeOwnerCredentialGenerationClient();
  });
  const local='http://127.0.0.1:'+server.address().port;
  const requests=[];
  async function api(route,path) {
    if (!/^\/api\/(?:device-enrollment\/|owner\/(?:session|csrf|login|packet-sharing|public-feed|alert-rules|alert-deliveries|observers\/))/.test(path)) return false;
    const req=route.request();
    const headers=await req.allHeaders();
    const original=new URL(req.url());
    assert.equal(original.origin,origin);
    const response=await fetch(local+path+original.search,{method:req.method(),redirect:'error',
      headers:{...headers,'x-forwarded-proto':'https'},body:req.postDataBuffer()});
    const cookies=response.headers.getSetCookie();
    const out={'content-type':response.headers.get('content-type'),'cache-control':response.headers.get('cache-control')??''};
    if(cookies.length)out['set-cookie']=cookies.join('\n');
    requests.push([path,response.status]);
    await route.fulfill({status:response.status,headers:out,body:Buffer.from(await response.arrayBuffer())});
    return true;
  }
  return {local,token,api,requests};
}

async function ingestion(config,addCleanup) {
  const {serveGateway}=await import('../src/device/main.ts');
  const {startConnector}=await import('../src/device/connector.ts');
  const {createPacketProcessor}=await import('../src/ingest/packetProcessor.ts');
  const {createIngestEvents}=await import('../src/ingest/events.ts');
  const events=createIngestEvents();
  const activity={packets:0,nodes:0,upserts:0,followUps:0,healthy:0,legacy:0,entry:0};
  events.onPacket(()=>activity.packets++);
  events.onNodeSeen(()=>activity.nodes++);
  events.onNodeUpsert(()=>activity.upserts++);
  let connector;
  const processor=createPacketProcessor({clientId:'guided-fixture',events,
    observeLegacy(item){activity.legacy++;connector?.observe(item)},
    markMqttPersistenceHealthy:()=>activity.healthy++,
    committedFollowUps:{start(){},schedule(){activity.followUps++},async close(){}}});
  processor.start();
  const signed=async packet=>{
    activity.entry++;
    await processor.process({topic:packet.topic,payload:packet.payload,qos:0},undefined,true);
  };
  connector=startConnector(config,signed,()=>true,processor.legacyThrough);
  const gateway=await serveGateway('127.0.0.1',0);
  addCleanup(async()=>{await gateway.close();await connector?.close();await processor.close();events.close()});
  await expect.poll(()=>connector.ready&&gateway.ready).toBe(true);
  const connect=async device=>{
    const ws=new WebSocket('ws://127.0.0.1:'+gateway.port+'/mqtt-device','mqtt');
    await once(ws,'open');
    const ack=once(ws,'message');
    ws.send(mqttPacket.generate(connectFrame(device)));
    assert.deepEqual((await ack)[0],Buffer.from([0x20,2,0,0]));
    return ws;
  };
  return {activity,events,processor,connect,async stopSigned(){
    await connector.close();connector=undefined;
  }};
}

test('browser, one-time account, live signed session, isolated probation, operator and public ingestion', {timeout:120_000},async t=>{
  assert.match(process.env.TEST_REDIS_URL??'',/^redis:\/\/127\.0\.0\.1:\d+(?:\/\d+)?$/);
  assert.match(process.env.UKMESH_DEVICE_RELAY??'',/^mqtt:\/\/127\.0\.0\.1:\d+$/);
  const {sql,auth,config,addCleanup}=await fixture(t);
  const store=await mainStore(t);
  const api=await ownerApi(auth,store,addCleanup);
  const ingest=await ingestion(config,addCleanup);
  const device=identity();
  const browser=await launch();
  addCleanup(()=>browser.close());
  const assetsFor = config.production ? () => publicAssets : undefined;
  const app=await openPage(browser,{origin,identity:device.key,api:api.api,webgl:false,assetsFor});
  const {page,click,step,go}=app;
  const saveAlert=()=>page.evaluate(async nodeId=>{
    const {csrfToken}=await (await fetch('/api/owner/csrf')).json();
    const reply=await fetch('/api/owner/alert-rules',{
      method:'POST',headers:{'content-type':'application/json','x-csrf-token':csrfToken},
      body:JSON.stringify({nodeId,ruleType:'offline_minutes',threshold:15,enabled:false}),
    });
    return [reply.status,(await reply.json()).error];
  },device.key);
  let socket;
  const send=packet=>socket.send(mqttPacket.generate(packet));
  await page.exposeFunction('usbSignature',device.prove);
  await page.exposeFunction('publishFromFixture',async()=>{socket=await ingest.connect(device)});
  const publicRows=async()=> (await store.query(`SELECT
    (SELECT count(*)::int FROM mesh.packets WHERE rx_node_id=$1) AS packets,
    (SELECT count(*)::int FROM core.nodes WHERE node_id=$1) AS nodes,
    (SELECT count(*)::int FROM mesh.packet_forwarding_outbox) AS forwarding`,[device.key])).rows[0];
  const before=await publicRows();
  const tables=await mainSnapshot(store);
  const tick=name=>page.getByRole('checkbox',{name}).check();
  let secret;
  try {
    await go('/flash?mode=register');
    await click('Antenna attached');await step('connect');await click('Connect by USB');await step('network');
    await page.getByRole('combobox',{name:/Reporting area/}).selectOption('LHR');
    await page.getByLabel('Owner username (optional)').fill('dev-observer');
    await click('Continue');await step('proof');await click('Prove ownership');await step('password');
    await click('Get my password');await click('Copy password');
    secret=await page.evaluate(()=>navigator.clipboard.readText());
    await page.evaluate(()=>navigator.clipboard.writeText(''));
    assert.equal(secret.length,24);
    await tick(/I have saved/);await click('Connect to UK Mesh');await step('waiting');
    await expect(page.locator('.guided-status')).toContainText('Connected, waiting for the first received packet');
    const usb=await app.fixture();
    assert.equal(usb.commands.some(cmd=>cmd.includes(secret)),false);
    assert.equal(usb.settings['mqtt.1.host'],config.origin.replace('https:', 'wss:')+'/mqtt-device');
    assert.equal(usb.settings['mqtt.1.topic.root'],config.topicRoot+'/{IATA}/{PUBLIC_KEY}/packets');
    assert.equal(usb.settings['mqtt.1.auth'],'device');
    await app.check();
    send({cmd:'publish',qos:0,retain:true,dup:false,topic:topic('LHR',device.key,'status'),payload:statusPayload(device.key)});
    send(publishFrame(device.key,{direction:'tx'}));
    await expect(page.locator('.guided-milestones li').nth(3)).toContainText('Yes');
    await expect(page.locator('.guided-milestones li').last()).toContainText('Waiting');
    send(publishFrame(device.key));
    await expect(page.locator('.guided-status')).toContainText('Private verification has started');
    await go('/login');
    await page.locator('#owner-username').fill('dev-observer');
    await page.locator('#owner-key').fill(secret);
    await click('Login');
    await expect(page.locator('.observer-check h3,.observer-check h4').first()).toHaveText('Verification in progress');
    assert.equal((await page.evaluate(()=>JSON.stringify([localStorage,sessionStorage,document.cookie]))).includes(secret),false);
    await page.reload();
    await expect(page.locator('.observer-check')).toContainText('Verification in progress');
    await expect(page.locator(config.production ? '.owner-node-identity__view' : '.owner-manage > summary')).toContainText('Field test');
    await expect(page.locator('#owner-access')).toHaveCount(0);
    if (config.production) await expect(page.locator('body')).not.toContainText('DEV test');
    const sharing=await page.evaluate(async key=>{
      const get=path=>fetch('/api/owner/'+path).then(response=>response.json());
      const feed=await get('public-feed');
      const rules=await get('packet-sharing?nodeId='+key);
      return [feed.featureEnabled,feed.eligible,feed.nodeCount,rules.featureEnabled,rules.destinations.length];
    },device.key);
    assert.deepEqual(sharing,[false,false,0,false,0]);
    // Even a disabled rule would persist the account and key beyond expiry.
    assert.deepEqual(await saveAlert(),[403,'Alerts require an approved repeater']);
    assert.deepEqual(await page.evaluate(async()=>[
      await (await fetch('/api/owner/alert-rules')).json(),
      await (await fetch('/api/owner/alert-deliveries')).json(),
    ]),[[],{deliveries:[]}]);
    await app.check();
  } catch(error) {
    // Emit route names and status codes only. No claims, cookies or login data.
    t.diagnostic(JSON.stringify(api.requests));
    throw error;
  }
  assert.equal(api.requests.filter(([path])=>path.endsWith('/credentials')).length,1);
  assert.equal((await sql.query('SELECT 1 FROM core.device_receipts')).rowCount,1);
  ingest.events.flushNodes();
  assert.ok(Object.values(ingest.activity).every(v=>v===0));
  assert.deepEqual(await publicRows(),before);
  assert.deepEqual(await mainSnapshot(store),tables);
  t.diagnostic('Probation left '+Object.keys(tables).length+' main tables and all processor entry/event counters unchanged');

  const ops=await browser.newContext({viewport:{width:1440,height:1000},serviceWorkers:'block'});
  const login=await ops.request.post(api.local+'/local-api/operator/login',{data:{token:api.token}});
  assert.equal(login.status(),200);
  const operator=await ops.newPage();
  await operator.route('**/*',route=>new URL(route.request().url()).origin===api.local?route.continue():route.abort());
  await operator.goto(api.local+'/observer-verification');
  await operator.locator('button[data-key]').first().click({timeout:6000});
  await expect(operator.getByRole('heading',{name:'Current evidence'})).toBeVisible();
  if(process.env.GUIDED_EVIDENCE)await operator.screenshot({path:join(process.env.GUIDED_EVIDENCE,'operator.png'),fullPage:true});
  await operator.locator('#decision-reason').fill('Verified independent fixture report');
  operator.once('dialog',dialog=>dialog.accept());
  await operator.locator('button[data-decision="approve"]').click();
  await expect(operator.locator('h2').first()).toContainText('trusted');
  await page.reload();
  await expect(page.locator('.observer-check')).toContainText('Verified');
  assert.deepEqual(await publicRows(),before);
  assert.deepEqual(await mainSnapshot(store),tables);
  send(publishFrame(device.key,{raw:'0D00AABBCCDD'}));
  await expect.poll(()=>ingest.activity.packets).toBe(1);
  ingest.events.flushNodes();
  assert.equal(ingest.activity.nodes,1);
  assert.equal(ingest.activity.entry,1);
  assert.equal(ingest.activity.legacy,0);
  assert.equal((await publicRows()).packets,1);
  assert.deepEqual((await store.query('SELECT upper(raw_hex) AS raw FROM mesh.packets')).rows,[{raw:'0D00AABBCCDD'}]);
  assert.equal((await sql.query('SELECT 1 FROM core.device_receipts')).rowCount,1);
  assert.equal((await sql.query('SELECT 1 FROM core.device_witnesses')).rowCount,0);
  assert.equal((await sql.query('SELECT 1 FROM core.device_audit WHERE action=$1',['approve'])).rowCount,1);
  assert.equal((await saveAlert())[0],201);
  assert.equal((await store.query('SELECT 1 FROM core.owner_alert_rules WHERE node_id=$1',[device.key])).rowCount,1);

  await page.context().close();
  await operator.context().close();
  await ingest.stopSigned();
  const original=identity();
  await ingest.processor.process(publishFrame(original.key,{raw:'0D00DDEEFF01'}));
  assert.equal(ingest.activity.packets,2);
  assert.equal(ingest.activity.legacy,1);
  assert.equal((await store.query('SELECT 1 FROM mesh.packets WHERE rx_node_id=$1',[original.key])).rowCount,1);
  // Ordinary ingestion can receive both feeds. The other site cannot be a
  // witness even when the radio identity and packet envelope are well formed.
  const opposite=publishFrame(original.key,{raw:'0D00DDEEFF02'});
  opposite.topic=opposite.topic.replace(/^[^/]+/,config.production?'meshcore-test':'meshcore');
  await ingest.processor.process(opposite);
  assert.equal(ingest.activity.packets,3);
  assert.equal(ingest.activity.legacy,1);
  socket.close();
});
