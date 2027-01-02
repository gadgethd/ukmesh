// Select complete static trees only in Playwright's intercepted origin. Never
// edit a running website, the source checkout, or an installed catalogue.
import assert from 'node:assert/strict';
import test from 'node:test';
import { execFileSync } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, readFile, rename, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkSetup } from '../../scripts/device-dev/verify-setup.mjs';
import { admin, base, expect, launch, openPage, root } from './guidedFixture.mjs';
import { boards } from '../src/features/mcrs/release.mjs';

const baseline='9e74c56cdffe1370900fab4d94a6070921014c7d';
const checkout=fileURLToPath(new URL('../../',import.meta.url));
async function previousSite(dir) {
  const input=execFileSync('git',['archive',baseline,'frontend','contracts','backend/package.json',
    'backend/package-lock.json','Dockerfile.backend','rf-coverage/SOURCE-OFFER.md'],
  {cwd:checkout,maxBuffer:32*1024*1024});
  execFileSync('tar',['-xf','-'],{cwd:dir,input});
  const cwd=join(dir,'frontend');
  await symlink(join(checkout,'frontend/node_modules'),join(cwd,'node_modules'),'dir');
  execFileSync(process.execPath,['scripts/glass.mjs'],{cwd,timeout:180_000,
    env:{PATH:process.env.PATH,HOME:process.env.HOME,RAYON_NUM_THREADS:'2'}});
  const previous=join(cwd,'glass/dist');
  assert.equal(JSON.parse(await readFile(join(previous,'build-target.json'))).target,'dev-website');
  assert.notEqual(await readFile(join(previous,'index.html'),'utf8'),await readFile(join(root,'index.html'),'utf8'));
  return previous;
}

test('Independent catalogue restore, baseline Glass rollback and guided re-enable on one origin',async t=>{
  const temp=await mkdtemp(join(tmpdir(),'ukmesh-rollback-'));
  t.after(()=>rm(temp,{force:true,recursive:true}));
  const previous=await previousSite(temp);
  const known=join(root,'mcrs-firmware');
  const {manifest,files}=await checkSetup(known);
  const pinned=JSON.parse(manifest);
  const catalogue=join(temp,'mcrs-firmware');
  const revision=join(catalogue,pinned.revision);
  await mkdir(revision,{recursive:true});
  const entry=join(catalogue,'catalog.json');
  await writeFile(entry,JSON.stringify({...pinned,revision:'0'.repeat(40)}));
  await assert.rejects(checkSetup(catalogue),/Unexpected catalogue revision/);
  let site=root;
  const browser=await launch();
  try {
    const app=await openPage(browser,{webgl:false,assetsFor:path=>path.startsWith('/mcrs-firmware/')?temp:site});
    const {page,click,step,fixture,state}=app;
    await app.go();
    await click('Antenna attached');await step('board');
    await click('Select '+boards[0].name);
    await click('Continue');await step('details');
    const field=label=>page.getByLabel(label,{exact:true});
    await field('Repeater name').fill('Test Hill');
    await field('Admin password').fill(admin);
    await field('Confirm admin password').fill(admin);
    await click('Continue');await step('flash');
    await page.getByRole('checkbox',{name:/I checked the board model, attached the antenna and backed up anything I need/}).check();
    await click('Flash MCRS');
    await expect(page.locator('.guided-feedback')).toContainText('Nothing was written');
    assert.equal((await fixture()).flashes.length,0);
    assert.equal(state.requests.some(path=>path.endsWith('.bin')),false);
    // Stage all known bytes, then replace only the manifest. Retry on the
    // same UI with a fresh port selection and the simulated ESP transport.
    for (const file of files.keys()) await copyFile(join(known,pinned.revision,file),join(revision,file));
    await writeFile(entry+'.new',manifest,{flag:'wx'});
    await rename(entry+'.new',entry);
    await checkSetup(catalogue);
    await click('Flash MCRS');await step('boot');
    assert.equal((await fixture()).flashes.length,1);
    assert.equal((await fixture()).chooser,2);
    await app.check();
    site=previous;
    const before=state.requests.length;
    // Reload on the same origin and keep the browser context in place.
    const response=await page.goto(base+'/flash');
    assert.equal(response?.status(),200);
    await expect(page.locator('.mcrs-page')).toBeVisible({timeout:30_000});
    await expect(page.locator('.guided-mcrs')).toHaveCount(0);
    await expect(page.locator('#mcrs-board option')).toHaveCount(boards.length+1);
    const restored=state.requests.slice(before);
    assert.equal(restored.includes('/mcrs-firmware/catalog.json'),true);
    assert.equal(restored.some(path=>path.includes('/device-enrollment/')),false);
    assert.equal((await fixture()).chooser,0);
    await app.check();
    site=root;
    await app.go();
    await expect(app.button('Antenna attached')).toBeVisible();
    assert.deepEqual(await readFile(entry),manifest);
    assert.equal((await fixture()).chooser,0);
    await app.check();
  } finally { await browser.close(); }
});
