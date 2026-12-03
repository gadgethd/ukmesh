import assert from 'node:assert/strict';
import { chromium, expect } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';

const { browserTest, origin } = browserLane('ENROLLMENT_BROWSER_TESTS', 'ENROLLMENT_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
browserTest('install page guides self-service enrollment and displays a credential once', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    let issued = false, proven = false, claimed = false;
    await page.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) return route.abort();
      if (url.pathname === '/api/runtime-config') return route.fulfill({ json: {
        version: 1, packetArcs: false, heatmap: false, privacyGeneration: 0, refreshAfterSeconds: 300,
      } });
      if (url.pathname.startsWith('/api/')) return route.fulfill({json:{}});
      return route.continue();
    });
    await page.route('**/api/mqtt-enrollment/*', async route => {
      const action = new URL(route.request().url()).pathname.split('/').pop();
      const body = route.request().postDataJSON() ?? {};
      if (action === 'options') return route.fulfill({json:{enabled:true}});
      if (action === 'start') {
        if (body.handle === 'taken') return route.fulfill({status:422,json:{error:'Invalid username.'}});
        assert.equal(body.handle, 'test-observer');
        issued = true;
        return route.fulfill({json:{digest:'a'.repeat(64)}});
      }
      if (action === 'prove') {
        assert.equal(body.signature, 'b'.repeat(128));
        proven = true;
        return route.fulfill({json:{state:'configuring'}});
      }
      if (!issued) return route.fulfill({status:410});
      if (proven && body.claim && !claimed) {
        claimed = true;
        return route.fulfill({json:{state:'ready',username:'test-observer',password:'synthetic-display-only'}});
      }
      return route.fulfill({json:{state:claimed ? 'receiving' : 'available',username:'test-observer'}});
    });
    await page.goto(origin + '/install#mqtt-registration');
    await page.getByLabel('Choose your MQTT username', {exact:false}).fill('taken');
    await page.getByLabel('Device public key').fill('a'.repeat(64));
    await page.getByRole('button', {name:'Get verification challenge'}).click();
    await expect(page.getByRole('alert')).toHaveText('Invalid username.');
    await page.getByLabel('Choose your MQTT username', {exact:false}).fill('test-observer');
    await page.getByRole('button', {name:'Get verification challenge'}).click();
    await page.getByLabel('Device signature').fill('b'.repeat(128));
    await page.getByRole('button', {name:'Verify ownership'}).click();
    await page.getByRole('button', {name:'Show MQTT settings'}).click({timeout:15000});
    await expect(page.getByText('synthetic-display-only',{exact:true})).toBeVisible();
    await Promise.all([page.waitForResponse(response => response.url().endsWith('/api/mqtt-enrollment/status') && response.status() === 200),
      page.reload({waitUntil:'domcontentloaded'})]);
    await expect(page.getByText('Packet received. Your observer is connected.')).toBeVisible();
    await expect(page.getByText('synthetic-display-only',{exact:true})).toHaveCount(0);
  } finally { await browser.close(); }
});
