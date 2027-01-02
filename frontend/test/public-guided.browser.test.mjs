// Exercise the actual public artifact at a virtual origin. HTTP, WebSocket
// and USB traffic stay inside the same local browser fixture as the DEV tests.
import assert from 'node:assert/strict';
import test from 'node:test';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { expect, launch, openPage } from './guidedFixture.mjs';

const site='https://www.ukmesh.com';
const dist=fileURLToPath(new URL('../dist/',import.meta.url));
const info=JSON.parse(await readFile(dist+'build-target.json','utf8'));
const manifest=JSON.parse(await readFile(dist+'.vite/manifest.json','utf8'));
const files=Object.keys(manifest);
const signed=info.publicGuided===true;

test('the public site never ships the conventional DEV broker writer',async()=>{
  assert.equal(info.target,'public-website');
  assert.equal(files.some(name=>name.endsWith('/McrsFlashPage.tsx')||name.endsWith('/LinkExistingRepeater.tsx')),false);
  assert.equal(files.some(name=>name.endsWith('/guided/GuidedFlasher.tsx')),signed);
  assert.equal(files.some(name=>name.endsWith('/PublicMcrsFlashPage.tsx')),signed);
  if (signed) {
    const guide=await readFile(dist+manifest['src/features/mcrs/guided/GuidedFlasher.tsx'].file,'utf8');
    assert.ok(guide.includes('wss://www.ukmesh.com/mqtt-device'));
    assert.ok(!guide.includes('dev.ukmesh.com') && !guide.includes('meshcore-test'));
  }
});

test('the public build keeps a working manual path with and without signed setup', {timeout:90_000}, async t=>{
  const browser=await launch();
  t.after(()=>browser.close());
  for (const origin of [site,'https://preview.invalid']) {
    const requests=[];
    const app=await openPage(browser,{origin,assetsFor:()=>dist,webgl:false,width:390,height:844,
      async api(route,path) {
        if (path!=='/api/observers/register') return false;
        requests.push(route.request().postDataJSON());
        await route.fulfill({json:{requestId:'R-103',status:requests.length===1?'pending':'already_received'}});
        return true;
      },
    });
    const {page}=app;
    await app.go('/install#mqtt-registration');
    if (signed && origin===site) {
      await page.getByRole('link',{name:'Request manual registration',exact:true}).click();
      await expect(page).toHaveURL(site+'/flash?mode=manual');
    }
    await expect(page.getByRole('button',{name:'Request manual registration'})).toBeVisible();
    const form=page.locator('.observer-registration');
    await expect(form).toContainText('UK Mesh operator');
    const submit=form.getByRole('button',{name:'Request manual registration'});
    const publicKey=form.getByLabel('Observer public key');
    await publicKey.fill('1234');
    await form.getByLabel('Reporting area').fill('mme');
    await form.getByLabel('Discord username').fill('test@example.invalid');
    await submit.click();
    assert.equal(await publicKey.evaluate(el=>el.validity.patternMismatch),true);
    assert.equal(requests.length,0);
    await publicKey.fill('AB'.repeat(32));
    await submit.click();
    await expect(form.getByRole('status')).toContainText('Request R-103 received');
    assert.deepEqual(requests,[{publicKey:'AB'.repeat(32),iata:'MME',name:'',contact:'test@example.invalid'}]);
    await submit.click();
    await expect(form.getByRole('status')).toContainText('already received request R-103');
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
    if (!signed || origin!==site) {
      await expect(page.locator('a[href^="/flash"]')).toHaveCount(0);
      assert.equal(app.state.routes.length,0);
    } else {
      await app.go('/flash?mode=migrate');
      await expect(page.locator('.guided-mcrs')).toContainText('Set up a repeater');
      await expect(page.locator('body')).not.toContainText(/\bDEV\b|Test signed reporting|one-hour test/i);
      assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
    }
    await app.check();
    await app.context.close();
  }
});
