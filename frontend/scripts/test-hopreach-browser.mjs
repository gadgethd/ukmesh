import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdir, readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { extname, resolve, sep } from 'node:path';
import { chromium, expect } from '@playwright/test';

const [input, screenshots] = process.argv.slice(2);
assert.ok(input, 'Pass the website directory containing tools/hopreach.');
const root = resolve(input);
const key = 'a'.repeat(64), peer = 'b'.repeat(64), hash = 'f'.repeat(16), planId = '1'.repeat(32);
const now = new Date().toISOString();
const northName = 'Fixture North <Summit> & Ridge';
const nodes = [
  { public_key: key, name: northName, lat: 54.54, lon: -3.49 },
  { public_key: peer, name: 'Fixture South', lat: 54.42, lon: -3.52 },
].map(node => ({ ...node, role: 'repeater', status: 'active', first_seen: now, last_heard: now }));
const packet = {
  hash, timestamp: now, observer_id: peer, src_node_id: key, route_type: 1,
  resolved_path: [key, peer], frame_bytes: 24, frame: { payloadLen: 18, hashSize: 2, hasTransport: false }, snr: 4,
};
const data = {
  '/api/hopreach/repeaters': {
    type: 'FeatureCollection', visibility_generation: 1,
    features: nodes.map(node => ({ type: 'Feature', geometry: { type: 'Point', coordinates: [node.lon, node.lat] }, properties: node })),
  },
  '/api/hopreach/nodes': { nodes },
  '/api/hopreach/scope-stats': { byRegion: [] },
  '/api/hopreach/links': { links: [{ a: key, b: peer, a_to_b: 5, b_to_a: 5 }] },
  ['/api/hopreach/packets/' + hash]: { packet, observations: [packet] },
  ['/api/hopreach/replay/' + hash]: { packet, observations: [packet], packets: [packet], liveness: [packet], hitCap: false },
  '/tools/hopreach/data/progress.json': { stage: 'done' },
  '/tools/hopreach/data/meta.json': {
    visibility_generation: 1, generated_at: now, coverage: {
      standard: { frequency_mhz: 868, tiles: [{ image: 'tiles/standard/0-0.png', bounds: { South: 52, West: -5, North: 57, East: 0 } }] },
      precision: { frequency_mhz: 868, tiles: [{ image: 'tiles/precision/0-0.png', bounds: { South: 52, West: -5, North: 57, East: 0 } }] },
    },
  },
};
const png = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=', 'base64');
const mime = {
  '.css': 'text/css', '.js': 'application/javascript', '.mjs': 'application/javascript',
  '.wasm': 'application/wasm', '.png': 'image/png', '.html': 'text/html',
  '.svg': 'image/svg+xml', '.json': 'application/json', '.woff2': 'font/woff2',
};
const nginxHeaders = await readFile(new URL('../../nginx.hopreach-headers.conf', import.meta.url), 'utf8');
const toolHeaders = Object.fromEntries([...nginxHeaders.matchAll(/^add_header ([\w-]+) "([^"]+)" always;$/gm)]
  .map(([, name, value]) => [name, value]));
const server = createServer(async (request, response) => {
  const { pathname } = new URL(request.url, 'http://127.0.0.1');
  const json = (value, status = 200) => response.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(value));
  try {
    if (Object.hasOwn(data, pathname)) return json(data[pathname]);
    if (pathname === '/api/spam/messages/status') return json({ activeIncidents: 0 });
    if (pathname.startsWith('/api/')) return json({}, 404);
    if (pathname.startsWith('/terrain-tiles') || /\/tiles\/(?:standard|precision)\/0-0\.png$/.test(pathname)) {
      return response.writeHead(200, { 'Content-Type': 'image/png' }).end(png);
    }
    const relative = pathname === '/hopreach' ? '/index.html' : pathname + (pathname.endsWith('/') ? 'index.html' : '');
    const file = resolve(root, '.' + relative);
    if (!file.startsWith(root + sep)) return response.writeHead(404).end();
    const bytes = await readFile(file);
    response.writeHead(200, {
      ...(pathname.startsWith('/tools/hopreach/') ? toolHeaders : {}),
      'Content-Type': mime[extname(file)] ?? 'application/octet-stream',
    }).end(bytes);
  } catch {
    response.writeHead(404).end();
  }
});
server.listen(0, '127.0.0.1');
await once(server, 'listening');
const origin = 'http://127.0.0.1:' + server.address().port;
const browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH });
async function newContext(width, blockBasemap = false) {
  const context = await browser.newContext({ viewport: { width, height: 900 }, serviceWorkers: 'block' });
  await context.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await context.route('**/*', route => {
    if (route.request().url().startsWith(origin)) return route.continue();
    if (blockBasemap && new URL(route.request().url()).hostname === 'tile.openstreetmap.org') {
      return route.fulfill({ status: 403 });
    }
    return route.fulfill({ contentType: 'image/png', body: png });
  });
  return context;
}

try {
  if (screenshots) await mkdir(screenshots, { recursive: true });
  for (const width of [320, 390, 768, 1440, 1920]) {
    const context = await newContext(width);
    const page = await context.newPage();
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(origin + '/');
    const explore = page.getByRole('button', { name: 'Explore', exact: true });
    const compactNavigation = width < 1120;
    if (compactNavigation) {
      await expect(explore).toBeVisible();
      await explore.click();
    } else {
      await expect(explore).toBeHidden();
    }
    const section = page.getByRole('navigation', { name: 'Main navigation' }).getByText('Analysis', { exact: true })
      .filter({ visible: true }).locator('..');
    const destination = section.getByRole('link', { name: 'HopReach', exact: true });
    await expect(destination).toHaveAttribute('href', '/hopreach');
    const icon = destination.locator('svg use');
    await expect(icon).toHaveAttribute('href', /^#ukmesh-nav-/);
    await expect.poll(() => icon.evaluate(element => element.getBBox().width)).toBeGreaterThan(0);
    const basemap = page.waitForRequest(request => new URL(request.url()).hostname === 'tile.openstreetmap.org');
    await destination.click();
    await expect(page).toHaveURL(origin + '/hopreach');
    assert.equal((await (await basemap).allHeaders()).referer, origin + '/');
    const topBar = page.getByRole('banner');
    await expect(topBar.getByRole('heading', { name: 'HopReach', exact: true })).toBeVisible();
    await expect(topBar.getByRole('button', { name: 'Reload view' })).toBeVisible();
    const finder = page.getByRole('button', { name: 'Find a page' });
    await finder.click();
    await page.getByRole('searchbox', { name: 'Search pages' }).fill('HopReach');
    await expect(page.getByRole('dialog', { name: 'Find a page' }).getByRole('link', { name: 'HopReach' })).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(topBar.getByRole('link', { name: 'Open full view' })).toHaveAttribute('href', '/tools/hopreach/');
    const frame = page.frameLocator('iframe[title="HopReach coverage and planning"]');
    await expect(frame.locator('#map .leaflet-control-zoom')).toBeVisible();
    await expect(frame.locator('#count-active')).toHaveText('2');
    await expect(frame.locator('.coverage-crisp').first()).toBeVisible();
    if (width === 1440) {
      const mode = frame.locator('#position-mode-select');
      await expect(mode.locator('option')).toHaveText(['Standard', 'Precision']);
      const detail = frame.getByRole('button', { name: 'Map detail', exact: true });
      await detail.press('Enter');
      await expect(mode).toBeHidden();
      await detail.press('Space');
      await mode.selectOption('precision');
      await expect(frame.locator('.coverage-crisp').first()).toHaveAttribute('src', /tiles\/precision\/0-0\.png/);
    }
    assert.equal(await frame.locator('html').evaluate(html => html.scrollWidth <= innerWidth), true);
    await frame.locator('#plan-toggle').click();
    await expect(frame.locator('#plan-panel')).toBeVisible();
    await expect(frame.locator('#plan-share, #plan-share-result')).toHaveCount(0);
    await expect(frame.locator('#plan-import-file')).toBeHidden();
    await expect(frame.locator('#plan-los-section')).toBeHidden();
    if (width >= 1440) {
      await expect.poll(async () => {
        const [legend, panel] = await Promise.all([
          frame.locator('.legend').boundingBox(), frame.locator('#plan-panel').boundingBox(),
        ]);
        return !!legend && !!panel && legend.x + legend.width <= panel.x;
      }).toBe(true);
    }
    if (screenshots && [390, 1440].includes(width)) await page.screenshot({ path: resolve(screenshots, 'hopreach-' + width + '.png') });
    if (width === 1440) {
      await frame.locator('[data-mode="add-repeater"]').click();
      await frame.locator('#map').click({ position: { x: 420, y: 235 } });
      await frame.locator('#plan-name').fill('Fixture private draft');
      const [jsonDownload] = await Promise.all([
        page.waitForEvent('download'), frame.locator('#plan-export').click(),
      ]);
      assert.match(jsonDownload.suggestedFilename(), /\.json$/);
      const exported = JSON.parse(await readFile(await jsonDownload.path(), 'utf8'));
      assert.equal(exported.name, 'Fixture private draft');
      assert.equal(exported.repeaters.length, 1);
      const [kmlDownload] = await Promise.all([
        page.waitForEvent('download'), frame.locator('#plan-export-kml').click(),
      ]);
      assert.match(kmlDownload.suggestedFilename(), /\.kml$/);
      assert.match(await readFile(await kmlDownload.path(), 'utf8'), /<Placemark>/);
      await frame.locator('#plan-save').click();
      await frame.locator('#plan-delete').click();
      const dialog = frame.getByRole('dialog', { name: 'Delete this local plan?' });
      await expect(dialog).toBeVisible();
      await dialog.getByRole('button', { name: 'Cancel' }).click();
      await expect(frame.locator('#plan-name')).toHaveValue('Fixture private draft');
      await frame.locator('#plan-delete').click();
      await dialog.getByRole('button', { name: 'Delete plan' }).click();
      await expect(frame.locator('#plan-name')).not.toHaveValue('Fixture private draft');
      await frame.locator('#plan-panel-close').click();
      await frame.locator('#sim-toggle').click();
      await expect(frame.locator('#sim-panel')).toBeVisible();
      await frame.locator('#sim-connectivity-source').selectOption('corescope');
      await frame.locator('#sim-replay-hash-input').fill(hash);
      const replay = page.waitForResponse(resp => new URL(resp.url()).pathname === '/api/hopreach/replay/' + hash);
      await frame.locator('#sim-replay-hash-go').click();
      assert.equal((await replay).status(), 200);
      await expect(frame.locator('#sim-replay-hash-status')).toContainText('Loaded 1 real observation');
      const markers = frame.locator('#map .leaflet-marker-icon.sim-marker-icon');
      await expect(markers).toHaveCount(2);
      const tooltip = frame.locator('.leaflet-tooltip');
      for (const marker of await markers.all()) {
        await marker.dispatchEvent('mouseover');
        if ((await tooltip.textContent({ timeout: 5_000 }))?.includes('Fixture North')) break;
        await marker.dispatchEvent('mouseout');
      }
      await expect(tooltip).toContainText(northName);
      const importedName = 'Survey "North" & Ridge';
      await frame.locator('#sim-setup-import-file').setInputFiles({
        name: 'weekend-survey.json', mimeType: 'application/json',
        buffer: Buffer.from(JSON.stringify({
          name: 'Weekend survey',
          nodes: [{ id: 'survey-north', source: 'planned', label: importedName, lat: 54.54, lon: -3.49 }],
          nodePrefsOverrides: { 'survey-north': { radio: { freqMhz: 869.618, bwKhz: 62.5, sf: 8, cr: 8 } } },
        })),
      });
      await expect(frame.locator('#sim-node-count-badge')).toHaveText('1');
      await frame.locator('#sim-open-nodes-modal').click();
      const settings = frame.getByRole('dialog', { name: 'Repeaters & settings' });
      await expect(settings.getByText(importedName, { exact: true })).toBeVisible();
      await expect(settings.locator('[data-field="radioFreqMhz"]')).toHaveValue('869.618');
      const freshContext = await newContext(width);
      const fresh = await freshContext.newPage();
      const shareRequests = [];
      fresh.on('request', request => {
        const requestPath = new URL(request.url()).pathname;
        if (/^\/api\/(?:hopreach\/)?plans(?:\/|$)/.test(requestPath)) shareRequests.push(requestPath);
      });
      await fresh.goto(origin + '/hopreach?plan=' + planId);
      const read = fresh.frameLocator('iframe');
      await expect(fresh.getByRole('link', { name: 'Open full view' })).toHaveAttribute('href', '/tools/hopreach/');
      await expect(fresh.locator('iframe')).toHaveAttribute('src', '/tools/hopreach/?embed=1');
      await fresh.route('**/tools/hopreach/data/meta.json?*', route =>
        route.fulfill({ json: { ...data['/tools/hopreach/data/meta.json'], visibility_generation: 2 } }));
      await fresh.reload();
      await expect(read.locator('#count-active')).toHaveText('2');
      await expect(read.locator('#last-updated')).toHaveText('Coverage unavailable');
      await expect(read.locator('.coverage-crisp')).toHaveCount(0);
      await fresh.goto(origin + '/tools/hopreach/?plan=' + planId);
      await expect(fresh.locator('#count-active')).toHaveText('2');
      assert.deepEqual(shareRequests, []);
      await freshContext.close();
    }
    assert.deepEqual(errors, []);
    await context.close();
    console.log(`HopReach workspace passed at ${width}px`);
  }
  const blockedContext = await newContext(390, true);
  await blockedContext.addInitScript(() => localStorage.setItem('hopreach.basemap', 'Satellite'));
  const blockedPage = await blockedContext.newPage();
  await blockedPage.goto(origin + '/hopreach');
  const blockedFrame = blockedPage.frameLocator('iframe[title="HopReach coverage and planning"]');
  // Leaflet clips each land polygon to the viewport, so offshore paths can be empty.
  await expect(blockedFrame.locator('.leaflet-ukmesh-outline-pane svg path:visible').first()).toBeVisible();
  await expect(blockedFrame.locator('.leaflet-control-attribution')).toContainText('Natural Earth');
  await expect(blockedFrame.locator('.ukmesh-dark-tiles')).toBeAttached();
  await blockedFrame.locator('#plan-toggle').click();
  await expect(blockedFrame.locator('#plan-panel')).toBeVisible();
  await blockedContext.close();
  console.log('HopReach uses the configured dark map and shows the UK outline when tiles are blocked.');
} finally {
  await browser.close();
  server.closeAllConnections();
  await new Promise(resolve => server.close(resolve));
}
