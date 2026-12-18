import assert from 'node:assert/strict';
import { chromium, expect as baseExpect, type Page } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';
import { browserLane, browserLaunchOptions } from '../../../test/browserLane.js';

const { browserTest, origin } = browserLane('MCRS_BROWSER_TESTS', 'MCRS_BROWSER_BASE_URL', 'http://127.0.0.1:4179');
const expect = baseExpect.configure({ timeout: 20_000 });
const glass = process.env['UKMESH_GLASS_BROWSER'] === '1';
const revision = 'abcdef12' + '3'.repeat(32);
const key = 'AB'.repeat(32);
const digest = '4'.repeat(64);
const signature = '5'.repeat(128);

async function fixture(page: Page) {
  if (glass) {
    await page.emulateMedia({ reducedMotion: 'reduce' });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  }
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    if (url.pathname.startsWith('/api/')) return route.fulfill({ json: {} });
    return route.continue();
  });
  await page.route('**/mcrs-firmware/catalog.json', route => route.fulfill({ json: {
    revision, images: { 'heltec-v4': { sha256: 'c'.repeat(64), bytes: 200_000 } },
  } }));
  await page.route('**/mcrs-firmware/*/heltec-v4.bin', route => route.fulfill({ body: 'invalid firmware' }));
}

function installSerialFixture(page: Page, classic = false) {
  return page.addInitScript({ content: `
    (() => {
      const { revision, key, digest, signature, classic } = ${JSON.stringify({ revision, key, digest, signature, classic })};
      const mock = { commands: [], wifi: false, packet: false, opened: 0 };
      Object.defineProperty(window, 'mcrsFixture', { value: mock });
      Object.defineProperty(navigator, 'serial', { value: { requestPort: async () => {
        let readable;
        let writable;
        return {
          get readable() { return readable; }, get writable() { return writable; },
          async close() { mock.opened--; },
          async open() {
            if (mock.opened++) throw new Error('Concurrent serial operation');
            let serial;
            readable = new ReadableStream({ start(controller) { serial = controller; } });
            writable = new WritableStream({
              write(data) {
                const command = new TextDecoder().decode(data).trim();
                mock.commands.push(command);
                let reply = 'OK';
                if (command === 'version') reply = 'MCRS 0.1.0+' + revision.slice(0, 8);
                if (command === 'get public.key') reply = (classic ? '  -> > ' : '> ') + key;
                if (command === 'wifi status') reply = mock.wifi ? 'Connected to Fixture Wi-Fi\\nIP: 192.0.2.5, Signal: -30 dBm' : 'Not connected';
                if (command === 'mqtt enroll ' + digest) reply = '-> ' + signature;
                if (command === 'mqtt restart') mock.packet = true;
                const bytes = new TextEncoder().encode(command + '\\r\\n' + reply + '\\r\\n');
                serial.enqueue(bytes.subarray(0, bytes.length - 2));
                serial.enqueue(bytes.subarray(bytes.length - 2));
              },
            });
          },
        };
      } } });
    })();` });
}

for (const expectedOwner of [null, 'fixture-owner']) {
  const label = expectedOwner ? 'signed-in owner' : 'new owner';
  browserTest('MCRS setup applies MQTT over USB for a ' + label, async () => {
    const browser = await chromium.launch(browserLaunchOptions());
    try {
      const page = await browser.newPage({ viewport: { width: 1280, height: 900 }, serviceWorkers: 'block' });
      page.setDefaultTimeout(40_000);
      page.on('pageerror', error => console.error('Browser fixture error:', error.message));
      await fixture(page);
      const requests: Array<{ action: string; body: unknown }> = [];
      let enrollment = 'start';
      await page.route('**/api/mqtt-enrollment/*', async route => {
        const action = new URL(route.request().url()).pathname.split('/').pop()!;
        const body = route.request().postDataJSON() ?? {};
        requests.push({ action, body });
        if (action === 'options') return route.fulfill({ json: {
          enabled: true, existingOwner: Boolean(expectedOwner), ownerUsername: expectedOwner,
        } });
        if (action === 'start') {
          assert.deepEqual(body, { publicKey: key, expectedOwner, ...(expectedOwner ? {} : { handle: 'fixture-repeater' }) });
          return route.fulfill({ json: { digest } });
        }
        if (action === 'prove') {
          assert.deepEqual(body, { signature, expectedOwner });
          enrollment = 'available';
          return route.fulfill({ json: { state: 'configuring' } });
        }
        assert.equal(body.publicKey, key);
        if (enrollment === 'start') return route.fulfill({ status: 410 });
        if (body.claim) return route.fulfill({ json: {
          publicKey: key, state: 'ready', username: expectedOwner ?? 'fixture-repeater',
          ...(expectedOwner ? {} : { password: 'x'.repeat(24) }),
        } });
        return route.fulfill({ json: { publicKey: key, state: enrollment } });
      });

      await installSerialFixture(page);

      if (glass && expectedOwner) {
        await page.route('**/api/owner/session', route => route.fulfill({ json: {
          ok: true, mqttUsername: expectedOwner, dashboard: { nodes: [] },
        } }));
        await page.goto(origin + '/login?view=link-repeater');
        await page.getByRole('button', { name: 'Set up a new board' }).click();
        await expect(page.getByRole('navigation', { name: 'Observer setup method' })).toHaveCount(0);
        await expect(page.getByRole('heading', { name: 'Already a UK Mesh observer?' })).toHaveCount(0);
      } else if (glass) {
        await page.goto(origin + '/flash');
        await expect(page.getByRole('heading', { name: 'Already a UK Mesh observer?' })).toBeVisible();
      } else {
        await page.goto(origin + '/install#mqtt-registration');
        await page.getByRole('link', { name: 'Open the MCRS flasher' }).click();
        await expect(page).toHaveURL(/\/flash$/);
        await expect(page).toHaveTitle(/MCRS repeater flasher/);
      }
      assert.equal(await page.evaluate(() => !!Reflect.get(window, 'mcrsFixture')), true, 'Serial fixture installed');
      assert.equal(await page.evaluate(() => !!navigator.serial), true);
      await expect(page.getByRole('button', { name: 'Flash MCRS', exact: true })).toBeDisabled();
      await page.getByLabel('Board model').selectOption('heltec-v4');
      await page.getByRole('checkbox').check();
      await page.getByRole('button', { name: 'Flash MCRS', exact: true }).click();
      await expect(page.getByRole('alert')).toContainText('failed its integrity check');
      await page.getByRole('button', { name: 'Configure existing DEV MCRS' }).click();
      await page.getByLabel('Wi-Fi network name').fill('Fixture Wi-Fi');
      await page.getByLabel('Wi-Fi password', { exact: true }).fill('fixture-wifi');
      await page.getByLabel('Repeater name').fill('Fixture repeater');
      await page.getByLabel('Repeater admin password').fill('fixture-admin');
      await page.getByLabel('Confirm admin password').fill('fixture-admin');
      await page.getByLabel('MQTT IATA area code').fill('ncl');
      await page.getByRole('button', { name: 'Save settings and reboot' }).click();
      await page.getByRole('button', { name: 'Check Wi-Fi', exact: true }).click();
      await expect(page.getByRole('alert')).toContainText('Wi-Fi has no IP address yet');
      assert.deepEqual(requests.map(r => r.action), glass && expectedOwner ? ['options'] : []);
      await page.evaluate(() => { Reflect.get(window, 'mcrsFixture').wifi = true; });
      await page.getByRole('button', { name: 'Check Wi-Fi', exact: true }).click();
      if (expectedOwner) {
        await expect(page.getByText('Owner account', { exact: false })).toBeVisible();
        await expect(page.getByLabel('Choose your MQTT username')).toHaveCount(0);
      } else {
        await page.getByLabel('Choose your MQTT username').fill('fixture-repeater');
      }
      await page.getByRole('button', { name: 'Get verification challenge' }).click();
      await page.getByRole('button', { name: 'Sign and verify over USB' }).click();
      await page.getByRole('button', { name: expectedOwner ? 'Continue to MQTT setup' : 'Show MQTT settings' }).click({ timeout: 15_000 });
      if (expectedOwner) {
        await expect(page.getByRole('link', { name: 'Open owner dashboard' })).toBeVisible();
        await page.getByLabel('Existing MQTT password').fill('fixture-mqtt-password');
      }
      await page.getByRole('button', { name: 'Apply MQTT settings over USB' }).click();
      await expect(page.getByRole('button', { name: 'MQTT settings applied' })).toBeDisabled();
      assert.equal(await page.evaluate(() => Reflect.get(window, 'mcrsFixture').packet), true);
      enrollment = 'receiving';
      await expect(page.getByText('Packet received. Your observer is connected.')).toBeVisible({ timeout: 15_000 });
      const network = JSON.stringify(requests);
      for (const secret of ['fixture-wifi', 'fixture-admin', 'fixture-mqtt-password', 'x'.repeat(24)]) assert.ok(!network.includes(secret));
    } finally {
      await browser.close();
    }
  });
}

browserTest('MCRS flasher is readable on a narrow unsupported browser and offers manual enrollment', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const context = await browser.newContext({ viewport: { width: 360, height: 800 }, serviceWorkers: 'block' });
    const page = await context.newPage();
    page.setDefaultTimeout(40_000);
    page.on('pageerror', error => console.error('Browser fixture error:', error.message));
    await fixture(page);
    await page.addInitScript({ content: "Object.defineProperty(navigator, 'serial', { value: undefined })" });
    await page.goto(origin + '/flash');
    await expect(page.getByRole('heading', { name: glass ? 'Choose your board' : 'MCRS repeater flasher' })).toBeVisible();
    await expect(page.getByText(/USB setup needs a desktop browser/)).toBeVisible();
    await expect(page.getByRole('button', { name: 'Flash MCRS', exact: true })).toBeDisabled();
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    const accessibility = await new AxeBuilder({ page }).include('.mcrs-page').analyze();
    assert.deepEqual(accessibility.violations.map(issue => issue.id), []);
    await page.getByRole('link', { name: glass ? 'Register observer' : 'Manual enrollment for existing observers' }).click();
    await expect(page.getByRole('heading', { name: glass ? 'Before you start' : 'Register observer' })).toBeVisible();
  } finally {
    await browser.close();
  }
});

browserTest('a signed-in owner can link an existing MeshCore-MQTT repeater without writing settings', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    page.setDefaultTimeout(40_000);
    await fixture(page);
    await installSerialFixture(page, true);
    const ownerUsername = 'fixture-owner';
    let linked = false;
    await page.route('**/api/owner/session', route => route.fulfill({ json: {
      ok: true, mqttUsername: ownerUsername, dashboard: { nodes: linked ? [{
        node_id: key, canonicalId: key, members: [key], network: 'unknown', name: null, pending: true,
      }] : [] },
    } }));
    await page.route('**/api/mqtt-enrollment/*', route => {
      const action = new URL(route.request().url()).pathname.split('/').pop();
      if (action === 'options') return route.fulfill({ json: { enabled: true, existingOwner: true, ownerUsername } });
      const body = route.request().postDataJSON();
      assert.equal(body.expectedOwner, ownerUsername);
      if (action === 'start') {
        assert.deepEqual(body, { expectedOwner: ownerUsername, publicKey: key });
        return route.fulfill({ json: { digest } });
      }
      if (action === 'prove') {
        assert.equal(body.signature, signature);
        linked = true;
        return route.fulfill({ json: { state: 'configuring' } });
      }
      assert.equal(body.publicKey, key);
      assert.equal(body.claim, undefined);
      return linked ? route.fulfill({ json: { publicKey: key, state: 'available' } }) : route.fulfill({ status: 410 });
    });

    await page.goto(origin + '/login');
    const nav = page.getByRole('navigation', { name: 'Main navigation' });
    await expect(nav.getByRole('link', { name: 'Link a repeater', exact: true })).toHaveCount(0);
    await page.getByRole('link', { name: 'Link a repeater', exact: true }).click();
    await expect(page).toHaveURL(origin + '/login?view=link-repeater');
    await expect(page.getByRole('heading', { name: 'Repeater owner dashboard' })).toBeVisible();
    const linking = page.getByRole('region', { name: 'Link a repeater', exact: true });
    await linking.getByRole('button', { name: 'Connect repeater over USB' }).click();
    await expect(linking.getByText('Owner account', { exact: false })).toBeVisible();
    await expect(page.getByLabel('Choose your MQTT username')).toHaveCount(0);
    await page.getByRole('button', { name: 'Get verification challenge' }).click();
    await page.getByRole('button', { name: 'Sign and verify over USB' }).click();
    await expect(page.getByText('Repeater linked to', { exact: false })).toBeVisible();
    assert.deepEqual(await page.evaluate(() => Reflect.get(window, 'mcrsFixture').commands), [
      'get public.key', 'get public.key', 'mqtt enroll ' + digest,
    ]);
    await page.getByRole('link', { name: 'Open owner dashboard' }).click();
    await expect(page.getByText('Awaiting first report')).toBeVisible();
    await expect(page.getByText('This repeater is linked to your account.', { exact: false })).toBeVisible();
  } finally {
    await browser.close();
  }
});

browserTest('the old linking URL opens the owner login without exposing the linking form', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    await fixture(page);
    await page.goto(origin + '/flash?mode=link');
    await expect(page).toHaveURL(origin + '/login?view=link-repeater');
    await expect(page.getByRole('heading', { name: 'Login', exact: true })).toBeVisible();
    await expect(page.getByRole('region', { name: 'Link a repeater', exact: true })).toHaveCount(0);
  } finally {
    await browser.close();
  }
});
