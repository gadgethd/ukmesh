// Verify the pinned catalogue. Staging requires an explicit opt-in that matches
// the local build metadata. This script never publishes files to a server.
import { readFile, mkdir, lstat, rename, writeFile } from 'node:fs/promises';
import { resolve, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';
import { boards, matchesApp, sha256, tableHash } from '../../frontend/src/features/mcrs/release.mjs';
import pinned from '../../frontend/src/features/mcrs/guided/setup.json' with { type:'json' };

const licenseDigest='a54e8dc14dec1b8985a62c0f7f976ad409fb6535c9522d941aa614b396d87abf';
export async function checkSetup(source) {
  const manifest=await readFile(join(source,'catalog.json'));
  assert.deepEqual(JSON.parse(manifest),pinned,'Unexpected catalogue revision, sources or hashes');
  const root=join(source,pinned.revision);
  const files=new Map([['LICENSE.txt',await readFile(join(root,'LICENSE.txt'))]]);
  assert.equal(await sha256(files.get('LICENSE.txt')),licenseDigest,'Unexpected licence');
  for (const board of boards) {
    const filename=board.id+'.bin';
    const image=await readFile(join(root,filename));
    const pin=pinned.images[board.id];
    assert.equal(image.length,pin.bytes,filename);
    assert.equal(await sha256(image),pin.sha256,filename);
    assert.equal(await sha256(image.subarray(0x8000,0x9000)),tableHash,filename);
    assert.ok(matchesApp(image.subarray(0x20000),board,'0.3.1+'+pinned.revision.slice(0,8)),filename);
    files.set(filename,image);
  }
  return {files,manifest};
}

async function stage(source,production) {
  const dist=fileURLToPath(new URL(production?'../../frontend/dist/':'../../frontend/glass/guided-dist/',import.meta.url));
  const targetName=production?'public-website':'dev-website';
  assert.equal(process.env.VITE_BUILD_TARGET,targetName);
  assert.equal(process.env[production?'VITE_PUBLIC_GUIDED_MCRS':'VITE_GUIDED_MCRS'],'true');
  assert.ok((await lstat(dist)).isDirectory() && (await lstat(join(dist,'index.html'))).isFile());
  const targetInfo=JSON.parse(await readFile(join(dist,'build-target.json'),'utf8'));
  assert.equal(targetInfo.target,targetName);
  assert.equal(targetInfo.publicGuided===true,production);
  const build=JSON.parse(await readFile(join(dist,'.vite/manifest.json'),'utf8'));
  assert.ok(Object.keys(build).some(key=>key.endsWith('/guided/GuidedFlasher.tsx')),'Missing guided flasher entry');
  const {files,manifest}=await checkSetup(source);
  const target=join(dist,'mcrs-firmware');
  await mkdir(target,{recursive:true});
  assert.ok((await lstat(target)).isDirectory());
  const revision=join(target,pinned.revision);
  await mkdir(revision,{recursive:true});
  assert.ok((await lstat(revision)).isDirectory());
  async function install(file,data) {
    const tmp=file+'.'+process.pid;
    await writeFile(tmp,data,{flag:'wx',mode:0o644});
    await rename(tmp,file);
  }
  for (const [name,data] of files) await install(join(revision,name),data);
  await install(join(target,'catalog.json'),manifest);
  await checkSetup(target);
}
if (process.argv[1] && resolve(process.argv[1])===fileURLToPath(import.meta.url)) {
  const source=process.argv[2];
  assert.ok(source,'Pass the reviewed mcrs-firmware directory');
  if (process.argv[3]==='--stage') await stage(source,false);
  else if (process.argv[3]==='--stage-public') await stage(source,true);
  else if (process.argv[3]) throw new Error('Unknown staging option');
  else await checkSetup(source);
  console.log('Verified three UK Mesh setup images and licence at '+pinned.revision);
}
