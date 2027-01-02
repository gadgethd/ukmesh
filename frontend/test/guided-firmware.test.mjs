import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { checkSetup } from '../../scripts/device-dev/verify-setup.mjs';
import { boards, compareVersions, isReviewed, matchesApp, probeSize, releaseNumber, sha256, tableHash,
  validCatalog, verifyUpgrade } from '../src/features/mcrs/release.mjs';
import { flashSetup, installUpgrade, planUpdate } from '../src/features/mcrs/guided/ota.mjs';
import { updateDecision } from '../src/features/mcrs/guided/software.ts';
import { setupBuild } from '../src/features/mcrs/guided/radio.ts';

// Slot tests use the signed-off DEV setup app sections on a memory-only
// device. They are not published and their digest is not an update pin.
const dir=process.env.DEV_FIRMWARE_SOURCE||fileURLToPath(new URL('../glass/guided-dist/mcrs-firmware',import.meta.url));
const {files,manifest}=await checkSetup(dir);
const commit=JSON.parse(manifest).revision;
const apps={},catalog={commit,build:setupBuild,version:'0.3.1',layoutSha256:tableHash,brokerVerification:true,
  usbEnrollment:true,format:'esp32s3-app',images:{}};
for(const b of boards){
  const data=files.get(b.id+'.bin').subarray(0x20000);
  apps[b.id]=data;
  catalog.images[b.id]={model:b.model,bytes:data.length,sha256:await sha256(data)};
}
test('Ordering excludes prereleases and ignores revision metadata, unqualified releases stay on hold',async()=>{
  for(const value of ['v1.0.0','0.3.2-rc','0.3.2+dirty','0.3.2+abcdef00-dirty','00.3.2','1.2','3.0.0/','1.2.3.4',null])assert.equal(releaseNumber(value),null);
  for(const [a,b,expected] of [['0.3.9','0.3.10',-1],['2.0.0','1.9.9',1],['0.3.2+aaaaaaab','0.3.2+ffffffff',0]])
    assert.equal(compareVersions(a,b),expected);
  assert.equal(await isReviewed(catalog),false);
  assert.equal(updateDecision({build:setupBuild},{catalog:null,latest:'0.3.2'}),'hold');
  assert.equal(updateDecision({build:setupBuild},{catalog:null,latest:'0.3.1',stale:true}),'unavailable');
  assert.equal(updateDecision({build:setupBuild},{catalog:null,latest:'0.3.1',stale:false}),'current');
  assert.equal(updateDecision({build:'0.3.0'},{catalog,latest:'0.3.2',stale:true}),'offer');
  assert.equal(updateDecision({build:'0.3.1+abcdef12'},{catalog,latest:'0.3.2'}),'hold');
});
test('All pinned S3 application sections verify, including the two distinct 8 MB models. Wrong hashes and merged binaries fail',async()=>{
  for(const b of boards){
    const app=apps[b.id];
    assert.ok(await verifyUpgrade(app,b,catalog));
    for(const other of boards)assert.equal(matchesApp(app,other,setupBuild),other===b);
    assert.equal(await verifyUpgrade(files.get(b.id+'.bin'),b,catalog),false);
    for(const offset of [0,12,32,48,80,1000,app.length-2]){
      const corrupt=Buffer.from(app);corrupt[offset]^=1;
      const bad={...catalog,images:{...catalog.images,[b.id]:{...catalog.images[b.id],sha256:await sha256(corrupt)}}};
      assert.equal(await verifyUpgrade(corrupt,b,catalog),false);
      assert.equal(await verifyUpgrade(corrupt,b,bad),false);
    }
  }
  for(const mismatch of [{brokerVerification:false},{usbEnrollment:false},{layoutSha256:'0'.repeat(64)},
    {format:'combined'},{images:{}},{commit:'1'.repeat(40)},{version:'0.3.2'}]){
    assert.equal(validCatalog({...catalog,...mismatch}),false);
  }
});
test('Alternating IDF records match independently calculated CRC values. Invalid and ambiguous states stop',()=>{
  const metadata=Buffer.alloc(8192,255);
  let selected=0x20000;
  for(const [i,crc] of [0x4743989a,0x55f63774,0xed4a5011,0x709d68a8,0xc8210fcd].entries()){
    const plan=planUpdate(metadata);
    assert.equal(plan.selected,selected);
    assert.equal(plan.target,i%2?0x420000:0x220000);
    assert.equal(plan.selector,i%2?0x10000:0xf000);
    assert.equal(Buffer.from(plan.record).readUInt32LE(28),crc);
    metadata.set(plan.record,plan.selector-0xf000);selected=plan.target;
  }
  for(const i of [0,4,24,28,221,4096,4124,8191]){
    const bad=Buffer.from(metadata);bad[i]^=1;assert.throws(()=>planUpdate(bad));
  }
  for(const bad of [metadata.subarray(1),Buffer.alloc(8192),Buffer.concat([metadata.subarray(4096),metadata.subarray(0,4096)])])
    assert.throws(()=>planUpdate(bad));
});

function rom(board=boards[0],fault='',updates=0) {
  const memory=Buffer.alloc((board.flashSize==='8MB'?8:16)*1024*1024,255);
  memory.set(files.get(board.id+'.bin').subarray(0x8000,0x9000),0x8000);
  memory.fill(0x1a,0x9000,0xf000);memory.fill(0x49,0x620000,0x660000);
  for(let i=0;i<updates;i++){
    const prev=planUpdate(memory.subarray(0xf000,0x11000));memory.set(prev.record,prev.selector);
  }
  const plan=planUpdate(memory.subarray(0xf000,0x11000));
  const installed={board,build:'0.3.0+11223344',key:'AB'.repeat(32)};
  const old=Buffer.from(apps[fault==='model'?boards[2].id:board.id]);
  old.write(installed.build,48);memory.set(old,plan.selected);
  if(fault==='layout')memory[0x8000]^=1;
  if(fault==='selector')memory[0xf010]^=1;
  const before=Buffer.from(memory),reads=[],writes=[],events=[];
  const transferChecksum=data=>createHash('md5').update(data).digest('hex');
  class Transport {
    async disconnect(){events.push('release')}
    async read(){return this.digest}
    slipWriter(data){return data}
  }
  class ESPLoader {
    constructor({transport}){this.transport=transport}
    async detectChip(){this.chip={CHIP_NAME:fault==='chip'?'ESP32':'ESP32-S3',
      getMajorChipVersion:()=>1,getMinorChipVersion:()=>3,getChipRevision:()=>{throw Error('Wrong S3 register')}}}
    async main(){
      await this.detectChip();
      assert.equal(await this.chip.getChipRevision(this),103);
      if(fault==='usb')await this.transport.write(new Uint8Array(1));
      await this.runStub();
    }
    async runStub(){this.IS_STUB=fault!=='stub'}
    async getSecurityInfo(){return {chipId:9,flashCryptCnt:fault==='encrypted'?1:0,parsedFlags:{
      SECURE_DOWNLOAD_ENABLE:fault==='protected',SECURE_BOOT_EN:fault==='boot'}}}
    async detectFlashSize(){return fault==='capacity'?'16MB':board.flashSize}
    async readFlash(address,size){
      reads.push([address,size]);
      const data=memory.subarray(address,address+size);
      this.transport.digest=fault==='checksum'?Buffer.alloc(16):Buffer.from(transferChecksum(data),'hex');
      return data;
    }
    async writeFlash({fileArray,eraseAll,calculateMD5Hash,reportProgress}){
      assert.equal(eraseAll,false);
      assert.equal(fileArray.length,1);
      assert.equal(calculateMD5Hash,transferChecksum);
      const [{address,data}]=fileArray;
      writes.push([address,data.length]);
      memory.set(data,address);
      reportProgress?.(0,data.length,data.length);
      if(address===plan.target&&fault==='corruption')memory[plan.target+3]^=1;
      if((address===plan.target&&fault==='interrupted')||(address===plan.selector&&fault==='lost')||
        (address===0&&fault==='setup'))throw Error('simulated disconnect');
    }
  }
  const port={writable:new WritableStream({write(){throw Error('USB loss')}})};
  const esp={ESPLoader,Transport,transferChecksum};
  const update=(data=apps[board.id])=>installUpgrade(port,installed,catalog,data,esp,(phase,value)=>events.push([phase,value]));
  return {port,esp,installed,plan,memory,before,reads,writes,events,update};
}

test('In-memory OTAs read back the entire inactive application before activation, preserving every other byte',async()=>{
  for (const board of boards) for(const count of [0,1,2,3]){
    const {plan,memory,before,reads,writes,events,update}=rom(board,'',count);
    await update();
    const data=apps[board.id];
    assert.deepEqual(reads.slice(0,3),[[0x8000,4096],[0xf000,8192],[plan.selected,probeSize]]);
    assert.deepEqual(reads.at(-1),[0xf000,8192]);
    let offset=0;
    for(const [address,bytes] of reads.slice(3,-1)){
      assert.equal(address,plan.target+offset);offset+=bytes;
    }
    assert.equal(offset,data.length);
    assert.deepEqual(writes,[[plan.target,data.length],[plan.selector,4096]]);
    assert.ok(events.findIndex(([phase])=>phase==='readback')<events.findIndex(([phase])=>phase==='activate'));
    assert.equal(events.at(-1),'release');
    before.set(data,plan.target);before.set(plan.record,plan.selector);
    assert.ok(memory.equals(before),'Unexpected change outside inactive slot and its selector record');
  }
});
test('No unsafe selection after USB loss, failed readback, equal version, wrong model, encryption or unknown storage',async()=>{
  for(const fault of ['corruption','interrupted','lost','encrypted','protected','boot','stub','chip','capacity','selector',
    'checksum','layout','model','usb','same','newer','asset']){
    const {update,plan,memory,writes,events,installed,port}=rom(boards[1],fault);
    if(fault==='same')installed.build='0.3.1+00000000';
    if(fault==='newer')installed.build='0.3.4';
    const data=Buffer.from(apps[boards[1].id]);if(fault==='asset')data[12]^=1;
    await assert.rejects(update(data),err=>fault==='lost'?err.recovery==='verify':err.recovery!=='verify');
    if(fault!=='selector')assert.equal(planUpdate(memory.subarray(0xf000,0x11000)).selected,fault==='lost'?plan.target:plan.selected);
    assert.equal(writes.length,fault==='lost'?2:['interrupted','corruption'].includes(fault)?1:0,fault);
    if(!['asset','same','newer'].includes(fault))assert.equal(events.at(-1),'release');
    assert.equal(port.writable.locked,false);
  }
});
test('Initial setup refuses a known wrong 8 MB model, and never auto-repeats an interrupted transfer',async()=>{
  for(const fault of ['model','setup','capacity','']){
    const b=boards[1],data=files.get(b.id+'.bin');
    const {esp,port,writes,events}=rom(b,fault);
    const run=()=>flashSetup(port,b,setupBuild,data,esp,(_,pct)=>events.push(pct));
    if(fault)await assert.rejects(run(),err=>fault==='setup'?err.recovery==='verify':/protected/.test(err.message));
    else await run();
    assert.equal(writes.length,fault==='model'||fault==='capacity'?0:1);
    assert.equal(events.includes(100),fault==='');
    assert.equal(events.at(-1),'release');
  }
});

test('Firmware downloads honour cancellation, exact decoded size and bounded catalogue responses',async()=>{
  const {firmwareBytes,transferSignal}=await import('../src/features/mcrs/firmware.ts');
  const cancel=new AbortController();
  const signal=transferSignal(10_000,cancel.signal);
  cancel.abort();
  assert.equal(signal.aborted,true);
  const bytes=new Uint8Array(256);
  assert.deepEqual(await firmwareBytes(new Response(bytes),256),bytes);
  await assert.rejects(firmwareBytes(new Response(bytes),257),/size check/);
  await assert.rejects(firmwareBytes(new Response(bytes,{headers:{'Content-Length':'9999999'}}),256),/size check/);
  let stopped=false;
  const stream=new ReadableStream({pull(c){c.enqueue(bytes)},cancel(){stopped=true}});
  await assert.rejects(firmwareBytes(new Response(stream),300),/size check/);
  assert.equal(stopped,true);
});
