import { createServer } from 'node:http';
import { readFile, rename, stat, unlink, writeFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { boards, compareVersions, isReviewed, releaseNumber, verifyUpgrade } from '../../../frontend/src/features/mcrs/release.mjs';
import { latestRelease } from './github.mjs';

const london=new Intl.DateTimeFormat('en-GB',{year:'numeric',month:'numeric',day:'numeric',timeZone:'Europe/London'});
export function untilMidnight(now) {
  // Search elapsed time, so this works even when the host runs in UTC or
  // the current London day has 23 or 25 hours.
  const date=london.format(now);
  let lo=0,hi=26*3600_000;
  while (hi-lo>1) {
    const mid=Math.floor((lo+hi)/2);
    if (london.format(now+mid)===date) lo=mid;
    else hi=mid;
  }
  return hi;
}

async function check(snapshot) {
  const {latest,catalog,files,checkedAt}=snapshot;
  if (!latest || releaseNumber(latest)!==latest || compareVersions(latest,'0.3.2')<0
      || !Number.isSafeInteger(checkedAt) || checkedAt<1 || checkedAt>Date.now()+60_000
      || !files || typeof files!=='object') throw new Error('Invalid snapshot');
  if (catalog===null && Object.keys(files).length===0) return snapshot;
  if (!await isReviewed(catalog) || compareVersions(latest,catalog.version)<0 ||
      Object.keys(files).length!==boards.length) throw new Error('Unreviewed manifest');
  for (const board of boards) {
    if (!await verifyUpgrade(files[board.id],board,catalog)) throw new Error('Unverified application image');
  }
  return snapshot;
}

export async function persist(file,snapshot) {
  const {latest,catalog,files,checkedAt}=await check(snapshot);
  const images=catalog?Object.fromEntries(boards.map(({id})=>[id,Buffer.from(files[id]).toString('base64')])):{};
  const temp=file+'.'+randomUUID()+'.tmp';
  try {
    await writeFile(temp,JSON.stringify({latest,catalog,checkedAt,images}),{mode:0o600,flush:true,flag:'wx'});
    await rename(temp,file);
  } catch(error) {
    await unlink(temp).catch(()=>{});
    throw error;
  }
}
export async function restore(file) {
  if ((await stat(file)).size>9*1024*1024) throw new Error('Invalid snapshot size');
  const {latest,catalog,images,checkedAt}=JSON.parse(await readFile(file,'utf8'));
  if (!images || typeof images!=='object'||Object.keys(images).length!==(catalog?boards.length:0)) throw new Error('Invalid snapshot images');
  const files=catalog?Object.fromEntries(boards.map(({id})=>[id,Buffer.from(images[id],'base64')])):{};
  return check({latest,catalog,files,checkedAt});
}

export function serve(current) {
  return createServer((req,res)=>{
    res.setHeader('Cache-Control','no-store');
    res.setHeader('X-Content-Type-Options','nosniff');
    if (!['GET','HEAD'].includes(req.method)) return res.writeHead(405).end();
    const {snapshot,stale}=current();
    if (req.url==='/mcrs-updates/catalog.json') {
      res.setHeader('Content-Type','application/json');
      return res.end(JSON.stringify({latest:snapshot?.latest ?? null,checkedAt:snapshot?.checkedAt ?? null,
        stale:!!stale,catalog:snapshot?.catalog ?? null}));
    }
    const catalog=snapshot?.catalog;
    const board=catalog && boards.find(({id})=>req.url==='/mcrs-updates/'+catalog.commit+'/'+id+'-upgrade.bin');
    if (!board) return res.writeHead(404).end();
    const data=snapshot.files[board.id];
    res.setHeader('Content-Type','application/octet-stream');
    res.setHeader('Content-Length',data.length);
    res.end(data);
  });
}

export async function start(file,port=8080,load=latestRelease,host='127.0.0.1') {
  let current,timer,failures=0,stale=true;
  try { current=await restore(file); }
  catch (error) { if (error.code!=='ENOENT') console.warn('Discarding an invalid MCRS update snapshot'); }
  const server=serve(()=>({snapshot:current,stale:stale || !current || Date.now()-current.checkedAt>26*3600_000}));
  server.listen(port,host);
  server.once('close',()=>clearTimeout(timer));
  async function refresh() {
    const started=Date.now();
    try {
      const next={...await load(current),checkedAt:Date.now()};
      if (current && (compareVersions(next.latest,current.latest)<0 ||
          (current.catalog && (!next.catalog||compareVersions(next.catalog.version,current.catalog.version)<0)))) {
        throw new Error('Refusing to roll back the verified snapshot');
      }
      await persist(file,next);
      current=next;
      failures=0;
      stale=false;
      console.info('MCRS firmware check',next.latest,'eligible',next.catalog?.version ?? 'none');
    } catch {
      failures++;
      stale=true;
      console.warn('MCRS firmware discovery unavailable. Retaining the last verified snapshot.');
    }
    const now=Date.now();
    const midnight=untilMidnight(now);
    const delay=failures>0 && failures<=4 ? Math.min(midnight,60_000*2**(failures-1)) : midnight;
    if (delay===midnight) failures=0;
    if (server.listening) timer=setTimeout(refresh,london.format(now)!==london.format(started)?1000:delay);
  }
  void refresh();
  return server;
}

if (import.meta.main) {
  const { UKMESH_DEVICE_ENV: site, UKMESH_DEVICE_ORIGIN: origin } = process.env;
  const dev = site==='dev' && origin==='https://dev.ukmesh.com';
  const production = site==='production' && origin==='https://www.ukmesh.com';
  if (!dev && !production) throw new Error('Unrecognised UK Mesh firmware host');
  await start('/data/latest.json',8080,latestRelease,'0.0.0.0');
}
