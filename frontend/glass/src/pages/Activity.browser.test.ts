import assert from 'node:assert/strict';
import { chromium, expect as check, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import distribution from './companion-archive.json';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const expect = check.configure({ timeout: 15_000 });

async function mockNetwork(page: Page) {
  const requests: string[] = [];
  const offline = { version: 8, sources: {}, layers: [{ id: 'base', type: 'background' }] };
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/*', async route => {
    const { origin: host, pathname } = new URL(route.request().url());
    if (host !== origin) return route.fulfill({ json: offline });
    if (!pathname.startsWith('/api/')) return route.continue();
    requests.push(route.request().method() + ' ' + pathname);
    if (pathname === '/api/runtime-config') return route.fulfill({ json: {
      version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 300,
    } });
    if (pathname === '/api/companion-activity') return route.fulfill({ json: [] });
    if (pathname === '/api/spam/messages/status') return route.fulfill({ json: {
      ongoing: false, activeIncidents: 0, totalIncidents: 0, messagesLast24h: 0, observersInvolved: 0,
      lastIncidentAt: null, updatedAt: new Date().toISOString(),
    } });
    if (pathname === '/api/spam/messages/incidents') return route.fulfill({ json: {
      filters: { status: 'all', minConfidence: 0, limit: 200, offset: 0 }, incidents: [], returned: 0,
    } });
    return route.fulfill({ json: {} });
  });
  return requests;
}

browserTest('switching the archived distribution changes neither the live counts nor the anonymous ranking', {timeout: 60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ viewport: {width: 320, height: 670} });
    await mockNetwork(page);
    await page.goto(origin + '/companion');
    await expect(page.getByText('No public companion messages in the last 24 hours.')).toBeVisible();
    const section = page.getByRole('region', {name: 'Archive · Most active senders'});
    const ranking = section.getByRole('region', {name: 'Archived companion rankings'});
    await expect(ranking.getByText('Radio 001', {exact: true})).toBeVisible();
    const rows = await ranking.innerText();
    const counts = await page.locator('.analysis-readouts').innerText();
    const control = section.getByRole('group', {name:'Count by'});
    const card = section.getByRole('region', {name:'Messages per sender'});
    await expect(card.getByRole('heading', {name:'Messages per sender'})).toBeVisible();
    for (const width of [320, 1440]) {
      await page.setViewportSize({width, height:800});
      for (const metric of ['Messages', 'Senders']) {
        const button = control.getByRole('button', {name:metric});
        await button.click();
        await expect(button).toHaveAttribute('aria-pressed', 'true');
        await expect(button).toHaveAttribute('aria-controls', 'distribution-chart');
        const total = distribution.buckets.reduce((sum, row) =>
          sum + row.senders * (metric === 'Messages' ? row.messages : 1), 0);
        await expect(card.getByRole('status')).toHaveText(total.toLocaleString('en-GB') + ' ' + metric.toLowerCase() + ' in the archive');
        const shown = await card.getByRole('listitem').locator('span').allTextContents();
        assert.equal(shown.reduce((n, v) => n + Number(v), 0), total);
        assert.equal(await ranking.innerText(), rows);
        assert.equal(await page.locator('.analysis-readouts').innerText(), counts);
        assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      }
    }
  } finally { await browser.close(); }
});

browserTest('Spam Watch requires opt-in, keeps its map still, and changes confidence locally', {timeout: 75_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ viewport: {width: 1440, height: 900} });
    const requests = await mockNetwork(page);
    await page.goto(origin + '/spam');
    const example = page.getByRole('region', { name: 'Spam Watch example' });
    await expect(page.getByText('No ongoing spam detected')).toBeVisible();
    await expect(example.locator('.scenario-map')).toHaveCount(0);
    const before = [...requests];
    await example.getByRole('button', {name: 'View example'}).click();
    assert.equal(new URL(page.url()).searchParams.get('example'), 'incident');
    const map = example.getByRole('region', {name:'Simulated incident map'});
    await expect(map.getByText('Example')).toBeVisible();
    await expect(example.locator('.scenario-badge')).toHaveText('Example');
    const timeline = example.getByRole('list', { name: 'Message timeline · 30 min' });
    await expect(timeline).toBeVisible();
    await expect(timeline.locator('li b')).toHaveText(['1', '2', '1', '3', '4', '5']);
    await expect(map.locator('.simulation-area').first()).toBeVisible();
    const geometry = () => map.evaluate(el => {
      const {x,y,width,height} = el.getBoundingClientRect();
      return [x + window.scrollX, y + window.scrollY, width, height];
    });
    const bounds = await geometry();
    const low = page.getByRole('checkbox', {name:'Include lower confidence'});
    for (let i = 0; i < 8; i++) {
      // Avoid auto-scrolling the document as the target and map are far apart on a phone.
      await low.evaluate(el => (el as HTMLInputElement).click());
      await expect(example.getByRole('group', {name:'Simulated areas'}).getByRole('button', { name:'Area B', exact:true })).toHaveCount(i%2 ? 0 : 1);
      assert.deepEqual(await geometry(), bounds);
    }
    await low.check();
    await example.getByRole('group', {name:'Simulated areas'}).getByRole('button', {name:'Area B', exact:true}).click();
    await expect(example.getByRole('heading', {name:/Area B · 38%/})).toBeVisible();
    await expect(timeline.locator('li b')).toHaveText(['1', '0', '1', '1', '0', '2']);
    // MapLibre adds provider attribution links. The example offers no incident action.
    await expect(example.locator('a:not(.maplibregl-ctrl-attrib a), form, .sm-watch')).toHaveCount(0);
    await example.getByRole('button', {name:'Hide example'}).click();
    await expect(map).toHaveCount(0);
    await expect(timeline).toHaveCount(0);
    assert.equal(new URL(page.url()).searchParams.has('example'), false);
    assert.deepEqual(requests, before);
    await page.reload();
    await expect(example.getByRole('button', {name:'View example'})).toBeVisible();
    assert.ok(requests.every(request => request.startsWith('GET ')));
  } finally { await browser.close(); }
});
