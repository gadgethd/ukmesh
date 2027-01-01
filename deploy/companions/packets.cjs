'use strict';
const http=require('node:http');
const {WebSocketServer}=require('ws');
const beacon=(process.env.BEACON_PACKET_ORIGIN || 'http://meshcore-beacon-ukmesh-beacon-server-1:8080') + '/api/v1/packets';
const visible='http://companion-origins:8083/tools/corescope/api/packets';
async function read(url,attempt=0){
  const res=await fetch(url,{signal:AbortSignal.timeout(7000),redirect:'error'});
  if(res.status===503&&url.startsWith(visible)&&attempt<2){
    await res.body?.cancel();
    await new Promise(done=>setTimeout(done,350*(attempt+1)));
    return read(url,attempt+1);
  }
  if(!res.ok)throw Error('upstream '+res.status);
  return res.json();
}
async function epoch(){
  const [a,b]=await Promise.all([read('http://backend:3000/api/runtime-config'),read('http://companion-origins:8082/beacon/readyz')]);
  if(!Number.isSafeInteger(a.privacyGeneration)||a.privacyGeneration<1||a.privacyGeneration!==b.generation||!b.registryVersion)throw Error('unready');
  return [b.generation,b.registryVersion].join('/');
}
async function fenced(fn){
  const before=await epoch(), data=await fn(before);
  if(before!==await epoch())throw Error('revision changed');
  return data;
}
// Derive the public hearing, path and radio fields exclusively from the current public projection.
function hearing(o){
  const hex=o.raw_hex?.toLowerCase();
  if(!hex||!/^(?:[0-9a-f]{2})+$/.test(hex)||hex.length<4)return;
  const h=parseInt(hex.slice(0,2),16), pos=(h&1)?2:10;
  const raw=hex.slice(pos,pos+2), path=parseInt(raw,16), hashSize=1+(path>>6),hopCount=path&63;
  const end=pos+2+hashSize*hopCount*2;
  if(hashSize>3||end>hex.length||!o.observer_id||!Number.isFinite(Date.parse(o.timestamp)))return;
  const pathBytes=hex.slice(pos+2,end);
  const resolvedPath=Array.from({length:hopCount},(_,i)=>({confidence:'none',nodes:[],hashBytes:pathBytes.slice(i*2*hashSize,(i+1)*2*hashSize)}));
  return {header:hex.slice(0,2),payload:hex.slice(end),codes:hex.slice(2,pos),obs:{
    id:o.id,observerId:o.observer_id,observerName:o.observer_name||undefined,iata:o.observer_iata||'',
    heardAt:Date.parse(o.timestamp),pathLength:{raw,hashSize,hopCount},pathBytes,
    rssi:o.rssi??undefined,snr:o.snr??undefined,sourceBroker:'UKMesh',resolvedPath
  }};
}
function summary(b,p){
  if(!p||p.hash!==b.packetHash||p.payload_type!==b.payloadType||p.route_type!==b.routeType)return;
  const frame=hearing(p);
  if(!frame)return;
  const o=frame.obs;
  return {packetHash:p.hash,payloadType:b.payloadType,payloadTypeName:b.payloadTypeName,routeType:b.routeType,routeTypeName:b.routeTypeName,
    firstHeardAt:Date.parse(p.first_seen)||o.heardAt,lastHeardAt:o.heardAt,observationCount:p.observation_count||1,
    scope:p.scope_name||undefined,latestObserver:{id:o.observerId,displayName:o.observerName,iata:o.iata,pathLength:o.pathLength,pathBytes:o.pathBytes}};
}
let pending=new Map();
function batch(version,cursor,offset=0){
  const key=version+"/"+cursor+"/"+offset;
  if(pending.has(key))return pending.get(key);
  const job=(async()=>{
    const suffix=cursor?'&cursor='+cursor:'';
    const until='&offset='+offset;
    const [n,c]=await Promise.all([read(beacon+'?limit=100'+suffix),read(visible+'?limit=220'+until)]);
    const eligible=new Map(c.packets.map(p=>[p.hash,p]));
    return {rows:n.items.map(b=>({time:b.lastHeardAt,offset:offset+c.packets.indexOf(eligible.get(b.packetHash)),value:summary(b,eligible.get(b.packetHash))})),more:n.hasMore,cursor:n.nextCursor};
  })().finally(()=>pending.delete(key));
  pending.set(key,job);return job;
}
function matches(p,q){
  for(const [key,value] of [['payloadTypes',p.payloadType],['routeTypes',p.routeType],['scopes',p.scope],['iatas',p.latestObserver.iata]]){
    if(q.get(key)&&!q.get(key).split(',').includes(String(value)))return false;
  }
  return p.packetHash.startsWith((q.get('hashPrefix')||'').toLowerCase());
}
async function list(version,q){
  let cursor=Number(q.get('cursor')||0);
  if(!Number.isSafeInteger(cursor)||cursor<0||cursor>Date.now()+60000)throw Error('bad cursor');
  let offset=Number(q.get("pageCursor")||0);
  if(!Number.isSafeInteger(offset)||offset<0||offset>100000)throw Error("bad offset");
  const limit=Math.max(1,Math.min(100,Math.trunc(Number(q.get('limit')))||50)),items=[];
  for(let i=0;i<4;i++){
    const page=await batch(version,cursor,offset);
    let advanced=offset;
    for(const row of page.rows){
      if(row.value)advanced=Math.max(advanced,row.offset-30);
      if(!row.value||!matches(row.value,q))continue;
      items.push(row.value);
      if(items.length===limit)return {items,hasMore:true,nextCursor:row.time,nextPageCursor:String(advanced)};
    }
    if(!page.more||!page.cursor||page.cursor===cursor)return {items,hasMore:false,nextCursor:null};
    offset=advanced;cursor=page.cursor;
  }
  return {items,hasMore:true,nextCursor:cursor,nextPageCursor:String(offset)};
}
async function detail(hash){
  const approved=(await read(visible+'?limit=1&hash='+hash)).packets.find(p=>p.hash===hash);
  if(!approved)return null;
  const [native,publicData]=await Promise.all([read(beacon+'/'+hash),read(visible+'/'+approved.id)]);
  if(native.packetHash!==hash||publicData.packet.hash!==hash)return null;
  const frames=publicData.observations.map(hearing).filter(f=>f&&f.payload===native.rawPayload.toLowerCase()&&f.header===native.header.raw.slice(0,2).toLowerCase());
  if(!frames.length)return null;
  const observations=frames.filter(f=>f.codes===frames[0].codes).map(f=>f.obs).sort((a,b)=>a.heardAt-b.heardAt);
  const first=observations[0].heardAt,last=observations.at(-1).heardAt,h=native.header;
  const result={packetHash:hash,header:{raw:h.raw.slice(0,2),payloadType:h.payloadType,routeType:h.routeType,payloadVersion:h.payloadVersion,payloadTypeName:h.payloadTypeName,routeTypeName:h.routeTypeName},
    rawPayload:native.rawPayload,decrypted:false,scope:approved.scope_name||undefined,observations,
    observationCount:observations.length,firstHeardAt:first,lastHeardAt:last,firstToLastMs:last-first};
  if(frames[0].codes){const t=Buffer.from(frames[0].codes,'hex');result.transportCodes={regionCode:t.readUInt16LE(0),subRegionCode:t.readUInt16LE(2)}}
  return result;
}
let active=0;
const server=http.createServer(async(req,res)=>{
  res.setHeader('Content-Type','application/json');res.setHeader('Cache-Control','no-store');
  function respond(code,value){res.statusCode=code;res.end(JSON.stringify(value))}
  if(req.method!=='GET'||req.url.length>1500)return respond(400,{});
  if(active>=16)return respond(503,{});
  active++;
  try{
    const {pathname,searchParams:q}=new URL(req.url,'http://local');
    const m=pathname.match(/^\/beacon\/api\/v1\/packets\/([0-9a-fA-F]{16})$/);
    const result=await fenced(async version=>{
      if(m)return detail(m[1].toLowerCase());
      if(pathname==='/beacon/api/v1/packets')return list(version,q);
      if(pathname==='/beacon/api/v1/scopes')return [...new Set((await batch(version,0)).rows.map(r=>r.value?.scope).filter(Boolean))].sort();
      return null;
    });
    respond(result?200:404,result||{error:{code:'not_found'}});
  }catch(e){console.warn('packet read unavailable',e.message.slice(0,55));respond(503,{error:{code:'unavailable'}})}
  finally{active--}
});
const wss=new WebSocketServer({server,path:'/tools/beacon/ws',maxPayload:4096,perMessageDeflate:false});
function send(s,data){if(s.readyState===1&&s.bufferedAmount<262144)s.send(JSON.stringify({v:1,...data}))}
wss.on('connection',(s,r)=>{
  if(r.headers.origin!=='https://www.ukmesh.com'||wss.clients.size>400)return s.close(1008);
  send(s,{type:'hello',serverTime:Date.now()});
  s.on('error',()=>s.terminate());
  s.on('message',buf=>{
    try{const m=JSON.parse(buf);
      if(m.type==='subscribe'){s.subscribed=true;s.iatas=Array.isArray(m.scope?.iatas)?m.scope.iatas:null;send(s,{type:'subscribed',subscriptionId:'public',id:m.id})}
      if(m.type==='unsubscribe')s.subscribed=false;
      if(m.type==='ping')send(s,{type:'pong',id:m.id});
    }catch{s.close(1008)}
  });
});
let previous,seen=new Map(),busy=false;
setInterval(async()=>{
 if(busy||!wss.clients.size)return;
 busy=true;
 try{
   const {version,page}=await fenced(async version=>({version,page:await batch(version,0)}));
   if(previous!==version){seen.clear();previous=version}
   const next=new Map();
   for(const {value:p} of page.rows.reverse()){
     if(!p)continue;
     next.set(p.packetHash,p.observationCount);
     if(!seen.size||seen.get(p.packetHash)===p.observationCount)continue;
     const o=p.latestObserver;
     const event={type:'event',event:'packetObservation',subscriptionId:'public',data:{packetHash:p.packetHash,packet:p,observation:{observerId:o.id,observerName:o.displayName,iata:o.iata,heardAt:p.lastHeardAt,pathLength:o.pathLength,pathBytes:o.pathBytes}}};
     for(const s of wss.clients)if(s.subscribed&&(!s.iatas||s.iatas.includes(o.iata)))send(s,event);
   }
   seen=next;
 }catch{for(const s of wss.clients)s.close(1013);seen.clear()}
 finally{busy=false}
},2500).unref();
if (require.main === module) server.listen(8098,'0.0.0.0');
module.exports = { server };
