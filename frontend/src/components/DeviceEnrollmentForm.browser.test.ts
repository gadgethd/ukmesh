import assert from 'node:assert/strict';
import { chromium, expect, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';

const { browserTest, origin } = browserLane('ENROLLMENT_BROWSER_TESTS', 'ENROLLMENT_BROWSER_BASE_URL', 'http://127.0.0.1:3004');

async function isolateEnrollmentPage(page: Page) {
  await page.route('**/*', async route => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    if (url.pathname === '/api/runtime-config') return route.fulfill({ json: {
      version: 1, packetArcs: false, heatmap: false, privacyGeneration: 0, refreshAfterSeconds: 300,
    } });
    if (url.pathname.startsWith('/api/')) return route.fulfill({json:{}});
    return route.continue();
  });
}

async function openEnrollment(page: Page, initialStatus: number) {
  const [response] = await Promise.all([
    page.waitForResponse(response => response.url().endsWith('/api/mqtt-enrollment/status')
      && response.request().method() === 'POST', { timeout: 15_000 }),
    page.goto(origin + '/install#mqtt-registration'),
  ]);
  assert.equal(response.status(), initialStatus);
  return page.locator('form.observer-registration').filter({
    has: page.getByRole('list', { name: 'Enrollment progress' }),
  });
}

browserTest('install page guides self-service enrollment and displays a credential once', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    let issued = false, proven = false, claimed = false;
    await isolateEnrollmentPage(page);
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
    const form = await openEnrollment(page, 410);
    const username = form.getByLabel('Choose your MQTT username');
    const publicKey = form.getByLabel('Device public key');
    const challenge = form.getByRole('button', { name: 'Get verification challenge' });
    await expect(form.locator('[aria-current=step]')).toHaveText('Device');
    await username.fill('taken');
    await publicKey.fill('a'.repeat(64));
    await expect(username).toHaveValue('taken');
    await expect(publicKey).toHaveValue('a'.repeat(64));
    const [rejection] = await Promise.all([
      page.waitForResponse(response => new URL(response.url()).pathname === '/api/mqtt-enrollment/start'
        && response.request().method() === 'POST' && response.request().postDataJSON()?.handle === 'taken',
      { timeout: 15_000 }),
      challenge.press('Enter'),
    ]);
    assert.equal(rejection.status(), 422);
    await expect(form.getByRole('alert')).toHaveText('Invalid username.');
    await username.fill('test-observer');
    await challenge.press('Enter');
    await expect(form.locator('[aria-current=step]')).toHaveText('Verify');
    await form.getByLabel('Device signature').fill('b'.repeat(128));
    await form.getByRole('button', {name:'Verify ownership'}).press('Enter');
    const settings = form.getByRole('button', {name:'Show MQTT settings'});
    await expect(settings).toBeVisible({ timeout: 15000 });
    await expect(form.locator('[aria-current=step]')).toHaveText('MQTT settings');
    await settings.press('Enter');
    await expect(form.locator('[aria-current=step]')).toHaveText('First packet');
    await expect(form.getByText('synthetic-display-only',{exact:true})).toBeVisible();
    await Promise.all([page.waitForResponse(response => response.url().endsWith('/api/mqtt-enrollment/status') && response.status() === 200),
      page.reload({waitUntil:'domcontentloaded'})]);
    await expect(form.getByText('Packet received. Your observer is connected.')).toBeVisible();
    await expect(form.getByText('synthetic-display-only',{exact:true})).toHaveCount(0);
  } finally { await browser.close(); }
});


browserTest('enrollment polls again when the broker is still configuring at claim time', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    await isolateEnrollmentPage(page);
    const username = 'fixture-observer';
    const password = 'x'.repeat(24);
    let claims = 0;
    let pollsAfterFirstClaim = 0;
    let releaseFirstPoll = () => {};
    const firstPoll = new Promise<void>(resolve => { releaseFirstPoll = resolve; });
    await page.route('**/api/mqtt-enrollment/options', route => route.fulfill({ json: { enabled: true } }));
    await page.route('**/api/mqtt-enrollment/status', async route => {
      if (route.request().postDataJSON()?.claim === true) {
        claims++;
        if (claims === 1) return route.fulfill({ status: 200, json: { state: 'configuring' } });
        if (claims === 2) return route.fulfill({ json: { state: 'ready', username, password } });
        return route.fulfill({ status: 409 });
      }
      if (claims === 1) {
        pollsAfterFirstClaim++;
        await firstPoll;
      }
      return route.fulfill({ json: claims >= 2 ? { state: 'waiting', username } : { state: 'available' } });
    });

    const form = await openEnrollment(page, 200);
    const showSettings = form.getByRole('button', { name: 'Show MQTT settings' });
    const passwordNotice = form.getByText('Save your MQTT password now.', { exact: false });
    const submitClaim = async () => {
      const [response] = await Promise.all([
        page.waitForResponse(response => response.url().endsWith('/api/mqtt-enrollment/status')
          && response.request().postDataJSON()?.claim === true, { timeout: 15_000 }),
        showSettings.press('Enter'),
      ]);
      assert.equal(response.status(), 200);
      return response.json();
    };
    try {
      assert.deepEqual(await submitClaim(), { state: 'configuring' });
      await expect(form.getByRole('status')).toHaveText('Configuring broker access…');
      await expect(passwordNotice).toHaveCount(0);
      await expect(form.locator('code')).toHaveCount(0);
    } finally {
      releaseFirstPoll();
    }
    await expect(showSettings).toBeVisible({ timeout: 15_000 });
    assert.ok(pollsAfterFirstClaim > 0);
    assert.equal(claims, 1);

    assert.deepEqual(await submitClaim(), { state: 'ready', username, password });
    await expect(passwordNotice).toBeVisible();
    await expect(form.getByText(username, { exact: true })).toHaveCount(1);
    await expect(form.getByText(password, { exact: true })).toBeVisible();
    await expect(showSettings).toHaveCount(0);
    const [resume] = await Promise.all([
      page.waitForResponse(response => response.url().endsWith('/api/mqtt-enrollment/status')
        && response.request().postDataJSON()?.claim !== true && response.ok(), { timeout: 15_000 }),
      page.reload({ waitUntil: 'domcontentloaded' }),
    ]);
    assert.deepEqual(await resume.json(), { state: 'waiting', username });
    await expect(form.getByText(username, { exact: true })).toHaveCount(1);
    await expect(form.getByText('If you missed the one-time password display, use account recovery below.')).toBeVisible();
    await expect(form.getByText(password, { exact: true })).toHaveCount(0);
    await expect(passwordNotice).toHaveCount(0);
    await expect(showSettings).toHaveCount(0);
    assert.equal(claims, 2);
  } finally { await browser.close(); }
});
