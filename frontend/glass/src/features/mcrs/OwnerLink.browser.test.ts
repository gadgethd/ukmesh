import assert from 'node:assert/strict';
import { chromium, expect as baseExpect, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../../test/browserLane.js';

// Run against the assembled glass DEV site. The base MCRS suite covers USB proof.
const { browserTest, origin } = browserLane('MCRS_BROWSER_TESTS', 'MCRS_BROWSER_BASE_URL', 'http://127.0.0.1:4179');
const expect = baseExpect.configure({ timeout: 20_000 });
const linkPath = '/login?view=link-repeater';
const expectedOwner = 'fixture-owner';
const publicKey = 'AB'.repeat(32);
const digest = '4'.repeat(64);
const signature = '5'.repeat(128);

type Session = 'valid' | 'mismatch' | 'expired' | 'signed-out' | 'proof-conflict' | 'status-conflict';
async function mockOwner(page: Page, session: Session) {
  let linked = false;
  let signedOut = session === 'signed-out';
  let sessionReads = 0;
  const ownerRequests: string[] = [];
  const proof: Array<{ action: string; body: unknown }> = [];
  const unexpected: string[] = [];
  await page.addInitScript(() => {
    localStorage.setItem('meshcore-cookie-consent-v1', '1');
    Object.defineProperty(navigator, 'serial', { value: undefined });
  });
  await page.routeWebSocket('**/*', () => {});
  await page.route('**/*', route => {
    const request = route.request();
    const { origin: host, pathname } = new URL(request.url());
    if (host !== origin) return route.abort();
    if (pathname.startsWith('/api/owner/') || pathname.startsWith('/api/mqtt-enrollment/')) ownerRequests.push(pathname);
    const path = request.method() + ' ' + pathname;
    switch (path) {
      case 'GET /api/owner/session':
        sessionReads++;
        if (signedOut) return route.fulfill({ status: 401 });
        return route.fulfill({ json: {
          ok: true, mqttUsername: expectedOwner, dashboard: { nodes: linked ? [{
            node_id: publicKey, canonicalId: publicKey, members: [publicKey], network: 'unknown', name: null, pending: true,
          }] : [] },
        } });
      case 'GET /api/owner/csrf':
        return route.fulfill({ json: { csrfToken: 'fixture-csrf' } });
      case 'POST /api/owner/login':
        if (!signedOut) return route.fulfill({ status: 409 });
        signedOut = false;
        return route.fulfill({ json: { ok: true, mqttUsername: expectedOwner, dashboard: { nodes: [] } } });
      case 'GET /api/owner/public-feed':
        return route.fulfill({ json: {
          featureEnabled: true, configured: false, brokerUrl: null, enabled: false, nodeCount: Number(linked),
          eligible: false, recentPacketCount: 0, topicFilters: [], lastForwardedAt: null,
        } });
      case 'GET /api/owner/packet-sharing':
        return route.fulfill({ json: { nodeId: publicKey, featureEnabled: true, enabled: false, destinations: [] } });
      case 'GET /api/mqtt-enrollment/options':
        return route.fulfill({ json: { enabled: true, existingOwner: !signedOut,
          ownerUsername: signedOut ? null : session === 'mismatch' ? 'different-owner' : expectedOwner } });
      case 'POST /api/mqtt-enrollment/start':
      case 'POST /api/mqtt-enrollment/prove':
      case 'POST /api/mqtt-enrollment/status': {
        const action = pathname.split('/').pop()!;
        proof.push({ action, body: request.postDataJSON() });
        if (action === 'start') return route.fulfill({ json: { digest } });
        if ((action === 'prove' && session === 'proof-conflict') || (action === 'status' && session === 'status-conflict')) {
          return route.fulfill({ status: 409, body: 'Conflict' });
        }
        if (action === 'prove') {
          if (session === 'expired') {
            signedOut = true;
            return route.fulfill({ status: 401 });
          }
          linked = true;
          return route.fulfill({ json: { state: 'configuring' } });
        }
        return linked ? route.fulfill({ json: { publicKey, state: 'available' } }) : route.fulfill({ status: 410 });
      }
      case 'GET /mcrs-firmware/catalog.json':
        return route.fulfill({ json: { revision: 'a'.repeat(40), images: { 'heltec-v4': { sha256: 'c'.repeat(64), bytes: 200_000 } } } });
    }
    if (request.method() !== 'GET') {
      unexpected.push(path);
      return route.abort();
    }
    if (pathname.startsWith('/api/')) return route.fulfill({ json: {} });
    return route.continue();
  });
  return { ownerRequests, proof, unexpected, sessionReads: () => sessionReads };
}

function ownerTest(name: string, session: Session, test: (page: Page, mock: Awaited<ReturnType<typeof mockOwner>>) => Promise<void>) {
  browserTest(name, async () => {
    // This is a form contract. Avoid running the glass animation in software rendering.
    const browser = await chromium.launch({ ...browserLaunchOptions(), args: ['--disable-gpu'] });
    try {
      const page = await browser.newPage({
        isMobile: session === 'signed-out', hasTouch: session === 'signed-out',
        serviceWorkers: 'block', reducedMotion: 'reduce', viewport: { width: session === 'expired' ? 390 : 1280, height: 900 },
      });
      page.setDefaultTimeout(20_000);
      const mock = await mockOwner(page, session);
      await test(page, mock);
      assert.deepEqual(mock.unexpected, []);
    } finally {
      await browser.close();
    }
  });
}

function linkingPanel(page: Page) {
  return page.getByRole('region', { name: 'Link a repeater', exact: true });
}

async function submitProof(page: Page) {
  await expect(page).toHaveURL(origin + linkPath);
  const linking = linkingPanel(page);
  await linking.getByRole('button', { name: 'Enter proof manually' }).click();
  await linking.getByLabel('Device public key').fill(publicKey.toLowerCase());
  await expect(linking.getByText(expectedOwner, { exact: true })).toBeVisible();
  await expect(linking.getByLabel('Choose your MQTT username')).toHaveCount(0);
  await linking.getByRole('button', { name: 'Get verification challenge' }).click();
  await expect(linking.getByText('mqtt enroll ' + digest, { exact: true })).toBeVisible();
  await linking.getByLabel('Device signature').fill(signature);
  await linking.getByRole('button', { name: 'Verify ownership' }).click();
  return linking;
}

// The first request must identify this repeater instead of resuming an unrelated enrollment.
const proofRequests = [
  { action: 'start', body: { publicKey, expectedOwner } },
  { action: 'prove', body: { signature, expectedOwner } },
];

ownerTest('the isolated preview leads to manual proof and a refreshed owner dashboard', 'valid', async (page, mock) => {
  await page.goto(origin + '/login?view=preview');
  const main = page.getByRole('main');
  const preview = main.getByRole('button', { name: 'Try linking', exact: true });
  await expect(preview).toBeEnabled();
  await expect(main.getByRole('navigation', { name: 'Owner portal sections' })).toHaveCount(0);
  await expect(main.getByRole('link', { name: /Health Check|Become an observer/i })).toHaveCount(0);
  await preview.click();
  const example = linkingPanel(page);
  await example.getByRole('button', { name: 'Connect example repeater' }).click();
  await example.getByRole('button', { name: 'Verify and link example' }).click();
  await expect(example.getByRole('status')).toContainText('Example repeater linked');
  const link = example.getByRole('link', { name: 'Sign in to link your repeater', exact: true });
  await expect(link).toHaveAttribute('href', linkPath);
  assert.deepEqual(mock.ownerRequests, []);
  await link.click();

  const linking = await submitProof(page);
  await expect(linking.getByRole('status')).toContainText('Repeater linked to ' + expectedOwner);
  await expect(linking.getByRole('button', { name: /MQTT settings|MQTT setup/ })).toHaveCount(0);
  const beforeReturn = mock.sessionReads();
  await linking.getByRole('link', { name: 'Open owner dashboard' }).click();
  await expect(page).toHaveURL(origin + '/login');
  await expect(linking).toHaveCount(0);
  await expect(main.getByText('Awaiting first report')).toBeVisible();
  assert.ok(mock.sessionReads() > beforeReturn, 'dashboard must refresh the signed-in session after linking');
  assert.deepEqual(mock.proof, [...proofRequests, { action: 'status', body: { publicKey, expectedOwner } }]);
});

ownerTest('returning owners reach manual proof and an expired session requires a fresh sign-in', 'expired', async (page, mock) => {
  await page.goto(origin + '/flash');
  const main = page.getByRole('main');
  await expect(main.getByRole('heading', { name: 'Already a UK Mesh observer?' })).toBeVisible();
  const link = main.getByRole('link', { name: 'Link a repeater in the owner portal' });
  await expect(link).toHaveAttribute('href', linkPath);
  await link.click();

  const linking = await submitProof(page);
  const alert = linking.getByRole('alert');
  await expect(alert).toContainText('Your owner session changed');
  await expect(alert.getByRole('link')).toHaveAttribute('href', '/login');
  await expect(linking.getByLabel('Device signature')).toHaveCount(0);
  await expect(linking.getByText(/Repeater linked to/)).toHaveCount(0);

  // A client-side query change alone would leave the old dashboard mounted.
  const beforeRecovery = mock.sessionReads();
  await Promise.all([
    page.waitForRequest(request => request.isNavigationRequest() && request.url() === origin + '/login'),
    alert.getByRole('link').click(),
  ]);
  await expect(page).toHaveURL(origin + '/login');
  await expect(main.getByLabel('MQTT username', { exact: true })).toBeVisible();
  assert.ok(mock.sessionReads() > beforeRecovery, 'recovery must check the owner session again');
  await main.getByLabel('MQTT username', { exact: true }).fill(expectedOwner);
  await main.getByLabel('MQTT password', { exact: true }).fill('fixture-password');
  await main.getByRole('button', { name: 'Login', exact: true }).click();
  await expect(main.getByRole('link', { name: 'Link a repeater', exact: true })).toBeVisible();
  await expect(linking).toHaveCount(0);
  assert.deepEqual(mock.proof, proofRequests);
});

ownerTest('mobile owners see their account route before both setup methods and keep linking intent through sign-in', 'signed-out', async (page, mock) => {
  const main = page.getByRole('main');
  const link = main.getByRole('link', { name: 'Link a repeater in the owner portal' });
  const methods = main.getByRole('navigation', { name: 'Observer setup method' });
  for (const [width, height] of [[320, 568], [390, 844]]) {
    await page.setViewportSize({ width, height });
    for (const path of ['/flash', '/flash?mode=manual']) {
      await page.goto(origin + path);
      await expect(link).toHaveCount(1);
      if (path === '/flash') {
        await expect(page.locator('#mcrs-board + .mcrs-usb-help')).toContainText('USB connection help');
      } else {
        await expect(main.getByLabel('Choose your MQTT username')).toBeVisible();
      }
      await expect(link).toBeInViewport({ ratio: 1 });
      await expect(link).toHaveAttribute('href', linkPath);
      const box = (await link.boundingBox())!;
      expect(box.y + box.height).toBeLessThan((await methods.boundingBox())!.y);
      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
      await link.click();
      await expect(page).toHaveURL(origin + linkPath);
      const purpose = main.getByRole('heading', { name: 'Link a repeater' });
      await expect(purpose).toBeInViewport();
      const credentials = main.getByLabel('MQTT username', { exact: true });
      expect((await purpose.boundingBox())!.y).toBeLessThan((await credentials.boundingBox())!.y);
    }
  }
  await main.getByLabel('MQTT username', { exact: true }).fill(expectedOwner);
  await main.getByLabel('MQTT password', { exact: true }).fill('fixture-password');
  await main.getByRole('button', { name: 'Login', exact: true }).click();
  await expect(linkingPanel(page).getByRole('button', { name: 'Enter proof manually' })).toBeVisible();
  await expect(page).toHaveURL(origin + linkPath);
  // Only the two visits to the public manual setup form check for a resumable session.
  // Signing in must never start a challenge or claim a device on its own.
  assert.deepEqual(mock.proof, [
    { action: 'status', body: { expectedOwner: null } },
    { action: 'status', body: { expectedOwner: null } },
  ]);
});

for (const conflict of ['proof-conflict', 'status-conflict'] as const) {
  ownerTest('a linking conflict keeps account ownership private at ' + conflict, conflict, async (page, mock) => {
    await page.goto(origin + linkPath);
    const linking = await submitProof(page);
    const alert = linking.getByRole('alert');
    await expect(alert).toContainText(conflict === 'proof-conflict' ? 'Check the signature' : 'Check My repeaters');
    await expect(alert).not.toContainText(/another username|already registered|different-owner/i);
    await expect(linking.getByText(/Repeater linked to/)).toHaveCount(0);
    assert.deepEqual(mock.proof.map(step => step.action), conflict === 'proof-conflict'
      ? ['start', 'prove'] : ['start', 'prove', 'status']);
  });
}

ownerTest('a different owner in enrollment options blocks linking before proof', 'mismatch', async (page, mock) => {
  await page.goto(origin + linkPath);
  const linking = linkingPanel(page);
  const alert = linking.getByRole('alert');
  await expect(alert).toContainText('Your owner session changed');
  await expect(alert.getByRole('link')).toHaveAttribute('href', linkPath);
  await expect(linking.getByRole('button')).toHaveCount(0);
  assert.deepEqual(mock.proof, []);
});
