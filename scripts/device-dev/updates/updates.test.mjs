import { test } from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, mkdir, readFile, readdir, writeFile, rm, copyFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createHash } from 'node:crypto';
import { boards, tableHash, isReviewed, sha256 } from '../../../frontend/src/features/mcrs/release.mjs';
import { latestRelease, download } from './github.mjs';
import { untilMidnight, persist, restore, serve, start } from './server.mjs';

const root='https://github.com/neilalexander/mcrs/releases';
const release=version=>({tag_name:'v'+version,draft:false,prerelease:false,assets:[],html_url:root+'/tag/v'+version});
const bytes=value=>Buffer.from(JSON.stringify(value));
const dir=async t=>{
  const path=await mkdtemp(join(tmpdir(),'ukmesh-updates-'));
  t.after(()=>rm(path,{recursive:true,force:true}));
  return path;
};
async function address(t,server) {
  t.after(()=>{server.closeAllConnections();server.close()});
  if(!server.listening)await once(server,'listening');
  return 'http://127.0.0.1:'+server.address().port+'/mcrs-updates/';
}

test('Midnight in London includes 23 and 25 hour days',()=>{
  assert.equal(untilMidnight(Date.parse('2026-03-29T00:00:00Z')),23*3600_000);
  assert.equal(untilMidnight(Date.parse('2026-10-24T23:00:00Z')),25*3600_000);
  assert.equal(untilMidnight(Date.parse('2026-07-14T22:59:59.999Z')),1);
  assert.equal(untilMidnight(Date.parse('2026-12-01T23:59:59.999Z')),1);
});

test('Only stable official metadata is displayed. Stock and unknown releases cannot publish applications',async()=>{
  for(const v of ['0.3.2','9.9.9']) {
    let calls=0;
    const info=await latestRelease(null,async url=>{
      calls++;
      assert.equal(url,'https://api.github.com/repos/neilalexander/mcrs/releases/latest');
      return bytes(release(v));
    });
    assert.equal(calls,1);
    assert.deepEqual(info,{latest:v,catalog:null,files:{}});
  }
  for(const altered of [{draft:true},{prerelease:true},{html_url:root+'/tag/v0.3.3'},{assets:null},
    release('0.3.3-rc.1'),release('0.3.2+12345678'),release('0.3.1')]) {
    await assert.rejects(latestRelease(null,async()=>bytes({...release('0.3.2'),...altered})),/stable MCRS/);
  }
});

test('Metadata fallback accepts only the official stable redirect, and downloads have hard byte and origin limits',async t=>{
  let next;
  const fetch=t.mock.method(globalThis,'fetch',async(url,config)=>{
    assert.equal(config.redirect,'manual');
    assert.ok(config.signal instanceof AbortSignal);
    if(String(url).endsWith('/releases/latest')&&String(url).includes('api.github'))return new Response('',{status:403});
    return next();
  });
  next=()=>new Response(null,{status:302,headers:{Location:root+'/tag/v0.3.2'}});
  assert.deepEqual(await latestRelease(null),{latest:'0.3.2',catalog:null,files:{}});
  next=()=>new Response(null,{status:302,headers:{Location:'https://example.invalid/releases/tag/v1.0.0'}});
  await assert.rejects(latestRelease(null),/rejected/);
  await assert.rejects(download(root,4096,'*/*',true),/redirect/);
  next=()=>new Response('12345');
  await assert.rejects(download(root,4),/Oversized/);
  next=()=>new Response('stub',{headers:{'content-length':'8000'}});
  await assert.rejects(download(root,5),/rejected/);
  fetch.mock.restore();
});

test('A startup outage leaves a verified empty cache marked stale. Invalid replacements never change it',async t=>{
  const file=join(await dir(t),'snapshot');
  const snapshot={latest:'0.3.2',catalog:null,files:{},checkedAt:Date.now()-5000};
  await persist(file,snapshot);
  for(const change of [{checkedAt:0},{latest:'0.1.2'},{latest:'1.2.3-rc'},{catalog:{}},{files:{unknown:Buffer.alloc(0)}}]) {
    await assert.rejects(persist(file,{...snapshot,...change}));
    assert.deepEqual(await restore(file),snapshot);
  }
  let loads=0;
  const server=await start(file,0,async()=>{loads++;throw Error('fixture outage')});
  const url=await address(t,server);
  const response=await fetch(url+'catalog.json');
  assert.match(response.headers.get('cache-control'),/no-store/);
  assert.deepEqual(await response.json(),{latest:'0.3.2',catalog:null,stale:true,checkedAt:snapshot.checkedAt});
  assert.equal(loads,1);
  assert.equal((await fetch(url+'catalog.json',{method:'POST'})).status,405);
  assert.equal((await fetch(url+'unknown.bin')).status,404);
  assert.equal((await fetch(url+'catalog.json',{method:'HEAD'})).status,200);
  await writeFile(file,'{}');
  await assert.rejects(restore(file));
});

// Non-executable ESP containers in a temporary test-only checkout. No test
// digest or bypass exists in the shipped release verifier or service.
async function syntheticRelease(t) {
  const path=await dir(t);
  const modules=join(path,'scripts/device-dev/updates');
  const source=join(path,'frontend/src/features/mcrs');
  await mkdir(modules,{recursive:true});await mkdir(source,{recursive:true});
  const version='9.0.1',commit='db'.repeat(20),build=version+'+'+commit.slice(0,8);
  const spec=release(version);
  const catalog={version,commit,build,brokerVerification:true,usbEnrollment:true,layoutSha256:tableHash,format:'esp32s3-app',images:{}};
  const assets=new Map();
  for(const {id,model,flashSize} of boards){
    const image=Buffer.alloc(0x20000+48);
    image[0]=0xe9;image[1]=1;image[3]=flashSize==='16MB'?0x40:0x30;image[12]=9;image[23]=1;
    image.writeUInt32LE(0x20000-32,28);image.writeUInt32LE(0xabcd5432,32);
    image.write(build,48);image.write('mcrs-esp32s3',80);image.write(model,112);
    image[0x20000+15]=image.subarray(32,0x20000).reduce((sum,b)=>sum^b,0xef);
    createHash('sha256').update(image.subarray(0,-32)).digest().copy(image,image.length-32);
    const digest=await sha256(image);
    catalog.images[id]={model,bytes:image.length,sha256:digest};
    const name='mcrs-'+id+'-v'+version+'-upgrade.bin';
    const url=root+'/download/v'+version+'/'+name;
    spec.assets.push({name,browser_download_url:url,state:'uploaded',size:image.length,digest:'sha256:'+digest});
    assets.set(url,image);
  }
  assert.equal(await isReviewed(catalog),false);
  const digest=await sha256(bytes(catalog));
  const code=await readFile(new URL('../../../frontend/src/features/mcrs/release.mjs',import.meta.url),'utf8');
  await writeFile(join(source,'release.mjs'),code.replace('Object.freeze([])','Object.freeze(["'+digest+'"])'));
  for(const name of ['github.mjs','server.mjs'])await copyFile(new URL(name,import.meta.url),join(modules,name));
  const worker=await import(pathToFileURL(join(modules,'github.mjs')));
  const server=await import(pathToFileURL(join(modules,'server.mjs')));
  return {spec,catalog,assets,path,worker,server};
}

test('All three reviewed assets are verified before atomic replacement and exact-path serving',async t=>{
  const {spec,catalog,assets,path,worker,server}=await syntheticRelease(t);
  let fault='',count=0;
  async function get(url){
    if(url.endsWith('/releases/latest'))return bytes(spec);
    if(url.endsWith('/commits/'+spec.tag_name))return Buffer.from(catalog.commit);
    if(url.endsWith('/partitions.csv'))return Buffer.from(fault==='layout'?'unknown':`# Name, Type, SubType, Offset, Size, Flags
nvs, data, nvs, 0x9000, 0x6000,
otadata, data, ota, 0xf000, 0x2000,
phy_init, data, phy, 0x11000, 0x1000,
factory, app, factory, 0x20000, 0x200000,
ota_0, app, ota_0, 0x220000, 0x200000,
ota_1, app, ota_1, 0x420000, 0x200000,
meshcore, data, undefined, 0x620000, 0x40000,
`);
    if(url.endsWith('config.rs'))return Buffer.from('APP_CONFIG_KEY: &str = "app.conf" APP_CONFIG_TEXT_VERSION: u8 = 1;');
    if(url.endsWith('client.rs'))return Buffer.from(fault==='tls'?'UnsecureProvider':'webpki_roots::TLS_SERVER_ROOTS');
    if(url.endsWith('cli.rs'))return Buffer.from(fault==='usb'?'':'UKMesh MQTT enrollment v1: mqtt_enroll');
    if(url.endsWith('tls.rs'))return Buffer.from('verify_for_usage( verify_is_valid_for_subject_name( cert.verify_signature(');
    const data=Buffer.from(assets.get(url));count++;
    if(fault==='image'&&url.includes('wsl3'))data[96]^=1;
    return data;
  }
  const snapshot={...await worker.latestRelease(null,get),checkedAt:Date.now()};
  assert.equal(count,3);
  assert.deepEqual(snapshot.catalog,catalog);
  const file=join(path,'snapshot');
  await server.persist(file,snapshot);
  assert.deepEqual(await server.restore(file),snapshot);
  const url=await address(t,serve(()=>({snapshot,stale:false})).listen(0,'127.0.0.1'));
  for(const board of boards) {
    const route=url+catalog.commit+'/'+board.id+'-upgrade.bin';
    const res=await fetch(route);
    assert.equal(res.status,200);
    assert.equal(await sha256(new Uint8Array(await res.arrayBuffer())),catalog.images[board.id].sha256);
    assert.equal((await fetch(route+'?name=x')).status,404);
  }
  count=0;
  for(fault of ['usb','tls','layout'])await assert.rejects(worker.latestRelease(null,get),/review/);
  assert.equal(count,0);
  fault='image';
  await assert.rejects(worker.latestRelease(null,get),/Invalid MCRS/);
  spec.assets[0].digest='sha256:'+'ab'.repeat(32);
  await assert.rejects(worker.latestRelease(snapshot,get),/Release changed/);
  assert.deepEqual(await server.restore(file),snapshot);
  assert.ok(!(await readdir(path)).some(entry=>entry.endsWith('.tmp')));
});
