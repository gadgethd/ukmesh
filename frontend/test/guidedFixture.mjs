// Browser-only fixture. Serve the built DEV assets from disk, with a local
// interception layer for transport. No requests may escape this context.
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { join, extname, resolve, sep } from 'node:path';
import assert from 'node:assert/strict';
import { chromium, expect as baseExpect } from '@playwright/test';
import { boards } from '../src/features/mcrs/release.mjs';
import setup from '../src/features/mcrs/guided/setup.json' with { type:'json' };

export const base='http://127.0.0.1:17851';
export const expect=baseExpect.configure({timeout:10_000});
export const root=fileURLToPath(new URL('../glass/guided-dist/',import.meta.url));
export const build='0.3.1+'+setup.revision.slice(0,8);
export const key='AB'.repeat(32);
export const password='DevFixture_Only_01234567';
export const admin='AdminFixture11';
export const wifi='WifiFixture12';
export const ssid='Fixture Wi-Fi';
export const launch=()=>chromium.launch({headless:true,executablePath:process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH,
  args:['--use-gl=angle','--use-angle=swiftshader','--enable-unsafe-swiftshader','--disable-background-networking']});

// Substitute only the physical USB/ROM boundary. The real catalogue,
// SHA-256 checks, serial parser, settings and React application all run.
const esp=`
export const transferChecksum=()=> '00'.repeat(16);
export class Transport {
  constructor(port){this.port=port}
  read(){return new Uint8Array(16)}
  disconnect(){return this.port.close()}
}
export class ESPLoader {
  constructor({transport}){this.transport=transport}
  async detectChip(){this.chip={CHIP_NAME:'ESP32-S3',getMajorChipVersion:()=>1,getMinorChipVersion:()=>0}}
  async getSecurityInfo(){return {chipId:9,flashCryptCnt:0,parsedFlags:{SECURE_BOOT_EN:false,SECURE_DOWNLOAD_ENABLE:false}}}
  async runStub(){this.IS_STUB=true}
  async main(){await this.transport.port.open();await this.detectChip();await this.runStub()}
  async detectFlashSize(){return window.boardFixture.flashSize}
  async readFlash(address,length){if(address!==0x8000)throw Error();return new Uint8Array(length).fill(255)}
  async writeFlash({fileArray,eraseAll,reportProgress}){
    if(eraseAll||fileArray.length!==1||fileArray[0].address!==0)throw Error();
    const data=fileArray[0].data;
    window.boardFixture.flashes.push(data.length);
    reportProgress(0,data.length,data.length);
    if(window.boardFixture.interrupt) throw Error()
  }
}`;
const types={'.html':'text/html','.js':'text/javascript','.css':'text/css','.json':'application/json','.geojson':'application/geo+json',
  '.woff2':'font/woff2','.bin':'application/octet-stream','.webp':'image/webp','.png':'image/png','.svg':'image/svg+xml','.ico':'image/x-icon','.txt':'text/plain'};

export function mockUsb({board,identity,version,webgl,serial,ssid,contrast}) {
  localStorage.setItem('meshcore-cookie-consent-v1','1');
  if (contrast) localStorage.setItem('meshcore-contrast','high');
  if (!webgl) {
    const get=HTMLCanvasElement.prototype.getContext;
    HTMLCanvasElement.prototype.getContext=function(type,...args){return String(type).startsWith('webgl')?null:get.call(this,type,...args)};
  }
  const state=window.boardFixture={key:identity,build:version,model:board.model,flashSize:board.flashSize,
    settings:{'wifi.ssid':ssid,name:'Field test',lat:'52.400000',lon:'-1.800000','radio.rxgain':'true','mqtt.1.host':'previous.example'},
    chooser:0,opened:0,closed:0,commands:[],flashes:[],wifi:true,clock:true,geo:0,report:false};
  Object.defineProperty(navigator,'geolocation',{value:{getCurrentPosition:()=>state.geo++,watchPosition:()=>state.geo++}});
  Object.defineProperty(navigator,'serial',{value:serial?{requestPort:async()=>{
    if(!navigator.userActivation.isActive)throw Error('Chooser requires interaction');
    state.chooser++;
    if(state.cancel){state.cancel=false;throw new DOMException('','NotFoundError')}
    return {
      getInfo(){return {usbVendorId:0x10c4,usbProductId:0xea60}},
      async setSignals(){},
      async close(){
        if(this.readable?.locked||this.writable?.locked){state.leak=true;return}
        state.closed++;
      },
      async open(){
        if(state.opened!==state.closed){state.leak=true;throw Error()}
        state.opened++;
        let serial;
        this.readable=new ReadableStream({start(c){serial=c}});
        this.writable=new WritableStream({async write(data) {
          const cmd=new TextDecoder().decode(data).trim();
          state.commands.push(cmd);
          const vals=state.settings;
          if(cmd===state.disconnect){serial.close();return}
          let result='OK';
          const match=/^set ([^ ]+) (.*)$/.exec(cmd);
          if(match){
            const [,name,value]=match;
            vals[name]=value==='""'?'':name==='radio'?value.replace('62.5,','62.500,'):name==='wifi.telnet'?'off':value;
          } else if(cmd==='unset mqtt.1'){
            for(const name of Object.keys(vals))if(name.startsWith('mqtt.1.'))delete vals[name];
          } else if(cmd.startsWith('unset ')) vals[cmd.slice(6)]=/^(unset lat|unset lon)$/.test(cmd)?'<null>':'';
          else if(cmd==='version') result='MCRS '+state.build;
          else if(cmd==='board')result=state.model;
          else if(cmd==='get public.key')result='> '+state.key;
          else if(cmd.startsWith('get '))result='> '+(vals[cmd.slice(4)]??'');
          else if(cmd==='status')result='Packets received: 12\r\nPackets sent: 4\r\nPacket errors: 0\r\nBattery: 3900mV';
          else if(cmd==='wifi status')result=state.wifi?'Connected to '+vals['wifi.ssid']+'\r\nIP: 192.0.2.12, Signal: -40 dBm':'Not connected';
          else if(cmd==='clock')result='Clock: '+(state.clock?Math.floor(Date.now()/1000):0);
          else if(cmd.startsWith('region default ')) {vals.region=cmd.slice(15);result='Default scope is now '+vals.region}
          else if(cmd==='region default')result='Default scope is '+vals.region;
          else if(cmd==='region list allowed')result=vals.region;
          else if(cmd.startsWith('mqtt enroll '))result='-> '+(window.usbSignature?await window.usbSignature(cmd.slice(12)):'4'.repeat(128));
          else if(cmd==='mqtt restart') {state.report=true;if(window.publishFromFixture)await window.publishFromFixture()}
          const payload=new TextEncoder().encode(cmd+'\r\n'+result+'\r\n');
          serial.enqueue(payload.slice(0,3));serial.enqueue(payload.slice(3,payload.length-1));serial.enqueue(payload.slice(-1));
        }});
      }
    }
  }}:undefined});
}

export const node=(identity=key)=>({node_id:identity,canonicalId:identity,members:[identity],pending:true,name:null,network:'unknown',
  lat:null,lon:null,role:null,advert_count:0,last_seen:null,iata:null});
export function status(state,extra={}) {
  const time=mins=>new Date(Date.now()+mins*60_000).toISOString();
  const day=1440;
  const extended=state==='extended';
  const accepted=state!=='registered';
  const age=state==='review'?8*day:extended||state==='trusted'?day:0;
  return {state:extended?'probation':state,connected:accepted&&!extended,method:'device',iata:'LHR',registeredAt:time(-age-616),
    activatedAt:time(-age-600),authenticatedAt:accepted?time(-age-599):null,lastStatusAt:accepted?time(extended?-190:-1):null,
    firstRxAt:accepted?time(-age-586):null,lastRxAt:accepted?time(extended?-192:-5):null,distinctReceptions:accepted?36:0,
    nextCheck:accepted&&state!=='trusted'?time(854):null,assessedThrough:age?time(-586):null,trustedAt:state==='trusted'?time(-583):null,
    extended:extended||state==='review',...extra};
}
export async function openPage(browser,opts={}) {
  const {board=boards[0],owner=null,identity=key,version=build,webgl=true,serial=true,contrast=false,
    width=1440,height=900,motion=false,api,origin=base}=opts;
  const context=await browser.newContext({viewport:{width,height},serviceWorkers:'block',reducedMotion:motion?'no-preference':'reduce',
    locale:'en-GB',contrast:contrast?'more':'no-preference',timezoneId:'Europe/London',permissions:['clipboard-read','clipboard-write']});
  const page=await context.newPage();
  const state={verification:status('registered'),owner,enabled:true,reception:false,online:true,authenticated:true,fresh:false,
    routes:[],actions:[],issues:[],external:new Set(),requests:[],deliveries:0,activations:0};
  page.setDefaultTimeout(13_000);
  await page.addInitScript(mockUsb,{board,identity,version,webgl,serial,ssid,contrast});
  page.on('pageerror',err=>state.issues.push(err.name+' '+err.message.slice(0,180)));
  const sensitive=value=>[password,wifi,admin].some(secret=>value.includes(secret));
  page.on('console',message=>{ if (sensitive(message.text())) state.issues.push('secret in log'); });
  await page.routeWebSocket('**/*',ws=>ws.close());
  await page.route('**/*',async route=>{
    const req=route.request(),url=new URL(req.url()),path=url.pathname;
    if (sensitive(url.href)||sensitive(req.postData()??'')||sensitive(JSON.stringify(req.headers())))state.issues.push('secret in network');
    if (url.origin!==origin){state.external.add(url.origin);return route.abort()}
    state.requests.push(path);
    const reply=(json,status=200)=>route.fulfill({status,json,headers:{'Cache-Control':'no-store'}});
    if (path.startsWith('/api/')) {
      if (api && await api(route,path))return;
      const body=req.postDataJSON?.();
      if (path==='/api/owner/session')return state.owner?reply({ok:true,mqttUsername:state.owner,dashboard:{
        nodes:[{...node(identity),name:state.setupName??null}],signedKeys:[identity],portalOnly:true}}):reply({},401);
      if (path==='/api/owner/csrf')return reply({csrfToken:'fixture-csrf'});
      if (path==='/api/owner/packet-sharing')return reply({featureEnabled:false,enabled:false,nodeId:identity,destinations:[]});
      if (path==='/api/owner/public-feed')return reply({featureEnabled:false,configured:false,brokerUrl:null,enabled:false,nodeCount:0,eligible:false,recentPacketCount:0,topicFilters:[],lastForwardedAt:null});
      if (path==='/api/owner/observers/'+identity+'/verification')return reply(state.verification);
      if (path.startsWith('/api/device-enrollment/')) {
        const action=path.split('/').pop();
        state.routes.push(action);
        if (req.method()==='POST'){
          if(req.headers()['x-csrf-token']!=='fixture-csrf')state.issues.push('missing csrf');
          state.actions.push(action);
        }
        if (action==='options'&&state.staleSession) {
          state.staleSession=false;
          return reply({error:'Session has been revoked'},401);
        }
        if (action==='options')return reply({enabled:state.enabled,owner:state.owner,regions:['ABZ','BFS','CWL','EDI','LHR','MME','NCL'],transport:true,temporary:state.temporary,migration:!!state.owner&&!state.temporary,pending:state.pending});
        if (action==='availability'){
          assert.deepEqual(Object.keys(body),['handle']);
          return body.handle==='occupied'?reply({error:'handle_unavailable'},422):reply({available:true});
        }
        if (action==='start'){
          if(body.handle==='occupied'||body.handle==='just-taken')return reply({error:'handle_unavailable'},422);
          state.link=body.operation==='link';
          state.start=body;
          if(!state.owner&&!body.handle)state.generated=true;
          state.username=state.owner||body.handle||'demo-observer';
          return reply({username:state.username,id:'fixture-id',digest:'1'.repeat(64),expires:Date.now()+600000});
        }
        if(action==='prove'){
          state.setupName=body.setupName;
          return reply({username:state.username,credentials:!state.owner,linked:state.link});
        }
        if(action==='credentials'){
          if(state.deliveries++)return reply({},410);
          if(state.lost)return route.abort();
          return reply({username:state.username,password});
        }
        if(action==='activate'){state.activations++;return reply({active:true})}
        if(action==='status')return reply({proved:true,configured:state.activations>0,credentials:false,username:state.username,
          expiresAt:state.temporary?state.verification.expiresAt:undefined,
          authenticated:state.authenticated,connected:state.online,status:state.fresh,received:state.reception,state:state.reception?'probation':'registered'});
      }
      return reply({});
    }
    if(path==='/mcrs-updates/catalog.json')return reply(state.updates??{latest:'0.3.2',catalog:null,stale:false,checkedAt:Date.now()});
    if(/^\/assets\/esp-[\w-]+\.js$/.test(path))return route.fulfill({contentType:'text/javascript',body:esp});
    if(path.endsWith('.bin')&&state.corrupt)return route.fulfill({body:'invalid firmware'});
    const directory=opts.assetsFor?.(path)??root;
    const file=resolve(directory,'.'+(req.isNavigationRequest()&&!extname(path)?'/index.html':path));
    if (!file.startsWith(resolve(directory)+sep)) return route.abort();
    try {const body=await readFile(file);return route.fulfill({contentType:types[extname(file)]||'application/octet-stream',body})}
    catch {return route.fulfill({status:404,body:''})}
  });
  const go=async(path='/flash')=>{await page.goto(origin+path,{waitUntil:'domcontentloaded'});if(path.startsWith('/flash')&&!path.includes('manual'))await page.locator('.guided-hardware').waitFor()};
  const button=name=>page.getByRole('button',{name,exact:true});
  const click=async name=>{await button(name).click()};
  const step=async name=>{
    try {
      await page.locator('.guided-mcrs[data-step="'+name+'"]').waitFor();
      await page.locator('.guided-fields:not([disabled])').waitFor({timeout:24_000});
    } catch {
      const feedback=await page.locator('.guided-feedback').textContent({timeout:1000}).catch(()=>'Missing setup');
      throw new Error('Did not reach '+name+'. '+(sensitive(feedback)?'Sensitive message':feedback));
    }
  };
  const fixture=()=>page.evaluate(()=>window.boardFixture);
  const configure=data=>page.evaluate(value=>Object.assign(window.boardFixture,value),data);
  async function check() {
    assert.deepEqual(state.issues,[]);
    assert.ok(![...state.external,...state.requests].some(value=>/ne\s*mesh|teesside-site/i.test(value)));
    const memory=await page.evaluate(()=>JSON.stringify([localStorage,sessionStorage,document.cookie]));
    assert.equal(sensitive(memory),false);
    const usb=await fixture();
    assert.equal(usb.leak,undefined);
    assert.equal(usb.opened,usb.closed);
    assert.ok(!usb.commands.some(cmd=>cmd.includes(password)));
  }
  const capture=async(label,fullPage=false)=>{
    const dir=process.env.GUIDED_EVIDENCE;
    if(!dir)return;
    await page.evaluate(()=>document.fonts.ready);
    // Full-page screenshots otherwise position sticky navigation halfway
    // through the captured content after the step title received focus.
    if(fullPage)await page.evaluate(()=>{
      document.querySelector('#site-main')?.scrollTo({top:0,behavior:'instant'});
      window.scrollTo({top:0,behavior:'instant'});
    });
    await page.waitForTimeout(360);
    for(const input of await page.locator('.guided-secret input').all()) assert.equal(await input.getAttribute('type'),'password');
    await page.screenshot({path:join(dir,label+'.png'),fullPage,animations:'allow'});
  };
  return {page,context,state,click,button,step,fixture,configure,check,go,capture};
}
