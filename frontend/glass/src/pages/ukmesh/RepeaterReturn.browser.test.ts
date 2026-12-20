import { after } from 'node:test';
import { chromium, expect as check, type Browser, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../../test/browserLane.js';
import { matchRecords } from './publicDirectory.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4173');
const expect = check.configure({ timeout: 10_000 });
let browser: Browser | undefined;
after(async () => { await browser?.close(); });

const query = matchRecords('Cambridge').length > 1 ? 'Cambridge' : 'Example relay';
const [first, second] = matchRecords(query);
const alias = 'Test, Café 99';
const live = [
  { node_id: 'a'.repeat(64), name: 'East relay', role: 2, lat: 55.12345, lon: -2.98765 },
  { node_id: 'b'.repeat(64), name: 'South relay', role: 2 },
  { node_id: 'c'.repeat(64), name: 'Private observer', role: 2 },
];

async function openPhone() {
  browser ??= await chromium.launch(browserLaunchOptions());
  const page = await browser.newPage({
    viewport: { width: 320, height: 640 }, hasTouch: true, serviceWorkers: 'block', reducedMotion: 'reduce',
  });
  const urls: string[] = [];
  const searches: string[] = [];
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/*', route => {
    const request = route.request();
    const url = new URL(request.url());
    urls.push(url.href);
    if (url.origin !== origin) return route.abort();
    if (url.pathname === '/tools/corescope/') {
      return route.fulfill({ contentType: 'text/html', body: '<title>Map</title><main id="app"><div id="liveMap" class="leaflet-container"><button class="leaflet-control-zoom-in">+</button></div></main>' });
    }
    if (url.pathname === '/api/runtime-config') return route.fulfill({ json: {
      version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 300,
    } });
    if (url.pathname === '/api/nodes/map') {
      const encoded = request.headers()['x-map-search'];
      const search = encoded ? decodeURIComponent(encoded) : '';
      if (encoded) searches.push(search);
      // Simulate an older backend that silently returns an unfiltered page.
      if (search === 'unacknowledged') return route.fulfill({ json: { nodes: live } });
      const nodes = search === alias ? live : live.filter(row => row.node_id === url.searchParams.get('q'));
      return route.fulfill({ headers: encoded ? { 'X-Map-Search-Applied': '1' } : {}, json: { nodes, page: { complete: true } } });
    }
    if (url.pathname.startsWith('/api/')) return route.fulfill({ json: [] });
    return route.continue();
  });
  return { page, urls, searches };
}

async function checkPrivate(page: Page, urls: string[], value: string) {
  const state = await page.evaluate(() => JSON.stringify([window.location.href, history.state, localStorage, sessionStorage]));
  expect(state).not.toContain(value);
  expect(urls.some(raw => {
    const url = new URL(raw);
    return [...url.searchParams.values()].includes(value) || decodeURIComponent(url.pathname).includes(value);
  })).toBe(false);
}

browserTest('Back restores the Home filter, open results and focus on a small phone, with no durable search', async () => {
  const { page, urls } = await openPhone();
  try {
    await page.goto(origin + '/?activity=archive');
    const field = page.getByRole('searchbox', { name: 'Find a repeater' });
    const rows = page.locator('#home-repeaters a[data-result]');
    await field.tap();
    await field.fill(query);
    await expect(rows.first()).toContainText(first.name);
    await rows.first().tap();
    await expect(page.locator('.archive-title h2')).toHaveText(first.name);
    await checkPrivate(page, urls, query);
    await page.goBack();
    await expect(page).toHaveURL(origin + '/?activity=archive');
    await expect(field).toHaveValue(query);
    await expect(field).toBeFocused();
    await expect(rows.nth(1)).toContainText(second.name);
    await expect(rows.nth(1)).toBeInViewport();
    const panel = await page.locator('#home-repeaters').boundingBox();
    const cards = await page.locator('.oh-readouts').boundingBox();
    expect(panel?.x).toEqual(cards?.x);
    expect(panel?.width).toEqual(cards?.width);
    await checkPrivate(page, urls, query);
    await field.press('ArrowDown');
    await expect(rows.first()).toBeFocused();
    await rows.nth(1).tap();
    await expect(page.locator('.archive-title h2')).toHaveText(second.name);
    await page.goBack();
    await expect(field).toBeFocused();
    await page.reload();
    await expect(field).toHaveValue('');
    await expect(rows).toHaveCount(0);
  } finally {
    await page.close();
  }
});

browserTest('Back restores the archive sort and filter and reopens mobile results', async () => {
  const { page, urls } = await openPhone();
  try {
    await page.goto(origin + '/repeater?record=999999');
    const input = page.getByRole('searchbox', { name: 'Find a repeater' });
    await input.fill(query);
    const sort = page.getByLabel('Sort repeaters');
    await sort.selectOption('name');
    const rows = page.locator('#archive-results a');
    const previous = await rows.first().locator('span').innerText();
    await rows.first().tap();
    await expect(page.locator('.archive-title h2')).toHaveText(previous);
    await expect(rows.first()).toBeHidden();
    await page.goBack();
    await expect(input).toBeFocused();
    await expect(input).toHaveValue(query);
    await expect(sort).toHaveValue('name');
    await expect(rows.first()).toContainText(previous);
    await expect(rows.nth(1)).toBeVisible();
    await checkPrivate(page, urls, query);
  } finally {
    await page.close();
  }
});

browserTest('empty DEV search leaves nearby access and dated archive matches in reach on phones', async () => {
  const { page, urls } = await openPhone();
  try {
    await page.goto(origin + '/repeater?directory=1');
    const input = page.getByRole('combobox', { name: 'Search repeaters' });
    await input.fill(query);
    const match = page.getByRole('option').first();
    await expect(match).toContainText('DEV archive · 13 Dec 2026');
    await expect(match).toContainText(first.name);
    await input.press('Shift+Tab');
    await expect(page.getByRole('link', { name: 'Archived repeaters' })).toBeFocused();
    await expect(input).toHaveAttribute('aria-expanded', 'false');
    await page.keyboard.press('Tab');
    await expect(input).toBeFocused();
    await expect(match).toContainText(first.name);
    // While the list is open the combobox hides outside controls from AT.
    // A sighted phone user can still tap Find nearby without dismissing it.
    await page.locator('.repeater-locate').tap({ trial: true });
    await match.tap();
    await expect(page).toHaveURL(origin + '/repeater?record=' + first.index);
    await page.goBack();
    await expect(input).toHaveValue(query);
    await expect(match).toContainText(first.name);
    await expect(input).toHaveAttribute('aria-expanded', 'true');
    await input.press('Escape');
    await expect(input).toHaveAttribute('aria-expanded', 'false');
    await expect(page.getByRole('button', { name: 'Find nearby' })).toBeVisible();
    await input.fill(alias);
    await expect(page.getByRole('option')).toHaveCount(2);
    await expect(match).toContainText(live[0].name);
    await expect(match).not.toContainText('DEV archive');
    await checkPrivate(page, urls, query);
  } finally { await page.close(); }
});

browserTest('former names stay in request headers across Home and DEV directory choices', async () => {
  const { page, urls, searches } = await openPhone();
  try {
    await page.goto(origin);
    const home = page.getByRole('searchbox', { name: 'Find a repeater' });
    await home.fill('unacknowledged');
    await expect.poll(() => searches).toContain('unacknowledged');
    await expect(page.locator('#home-repeaters p')).toContainText('DEV search unavailable');
    await expect(page.locator('#home-repeaters a[data-result]')).toHaveCount(0);
    await home.fill(alias);
    await expect(page.locator('#home-repeaters a[data-result]')).toHaveCount(2);
    await home.press('Enter');
    await expect(page).toHaveURL(origin + '/repeater?node=' + live[0].node_id);
    await expect(page.getByRole('heading', { name: live[0].name })).toBeVisible();
    await checkPrivate(page, urls, alias);
    await page.goBack();
    await expect(home).toBeFocused();
    await expect(home).toHaveValue(alias);
    await page.locator('#home-repeaters a[data-result]').nth(1).tap();
    await expect(page.getByRole('heading', { name: live[1].name })).toBeVisible();

    const input = page.getByRole('combobox', { name: 'Search repeaters' });
    await input.fill('x');
    await expect(page.getByText('Type at least two characters')).toBeVisible();
    // Allow the live lookup debounce to elapse.
    await page.waitForTimeout(400);
    expect(searches).not.toContain('x');
    await input.fill(alias);
    await expect(page).toHaveURL(origin + '/repeater?directory=1');
    const choices = page.getByRole('option');
    await expect(choices).toHaveCount(2);
    await choices.first().tap();
    await expect(page.getByRole('heading', { name: live[0].name })).toBeFocused();
    await page.goBack();
    await expect(input).toHaveValue(alias);
    await expect(input).toBeFocused();
    await expect(choices).toHaveCount(2);
    await checkPrivate(page, urls, alias);
    await choices.nth(1).tap();
    await expect(page.getByRole('heading', { name: live[1].name })).toBeVisible();
    expect(searches).toContain(alias);
    expect(urls.some(raw => {
      const q = new URL(raw).searchParams.get('q');
      return q && !live.some(row => row.node_id === q);
    })).toBe(false);
  } finally {
    await page.close();
  }
});

browserTest('a repeater with traffic shows signal and link windows directly on a phone', async () => {
  const { page } = await openPhone();
  try {
    const id = live[0].node_id;
    const now = new Date().toISOString();
    await page.route('**/api/nodes/' + id + '/history?**', route => route.fulfill({ json: [
      { time: now, src_node_id: id, hop_count: 2, rssi: -103, snr: 4 },
    ] }));
    await page.route('**/api/nodes/' + id + '/links**', route => route.fulfill({ json: [
      { peer_id: live[1].node_id, peer_name: live[1].name, observed_count: 5, itm_path_loss_db: 109,
        count_this_to_peer: 3, count_peer_to_this: 2, last_observed: now, recent_count_72h: 1 },
    ] }));
    await page.goto(origin + '/repeater?node=' + id);
    const signal = page.locator('.repeater-details-card__section').filter({ hasText: 'Signal & path health' });
    await expect(signal.getByText('Packets sampled · 24h')).toBeVisible();
    await expect(signal.getByText('Confirmed links · all time')).toBeVisible();
    await expect(signal.getByText('Active links · 72h')).toBeVisible();
    await expect(signal.getByText('109 dB')).toBeVisible();
    await expect(signal.locator('details')).toHaveCount(0);
    expect(await signal.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  } finally { await page.close(); }
});

browserTest('opening the live map preserves the repeater without sending precise coordinates in request URLs', async () => {
  const { page, urls } = await openPhone();
  try {
    const node = live[0];
    await page.goto(origin + '/repeater?node=' + node.node_id);
    const link = page.getByRole('link', { name: 'View on Live Map' });
    await expect(link).toHaveAttribute('href', /^\/live-map#\?node=/);
    await link.tap();
    await expect(page).toHaveURL(new RegExp('/live-map#\\?node=' + node.node_id));
    await page.reload();
    const frame = page.locator('iframe[title="CoreScope Live Map"]');
    const full = page.getByRole('link', { name: 'Open full view' });
    for (const [element, attribute] of [[frame, 'src'], [full, 'href']] as const) {
      await expect(element).toHaveAttribute(attribute, /#\/live\?/);
      const url = new URL((await element.getAttribute(attribute))!, origin);
      expect(url.search).toBe('');
      const state = new URLSearchParams(url.hash.split('?')[1]);
      expect(state.get('node')).toBe(node.node_id);
      expect(state.get('lat')).toBe(String(node.lat));
      expect(state.get('lon')).toBe(String(node.lon));
      expect(state.get('zoom')).toBe('13');
    }
    expect(urls.some(raw => new URL(raw).pathname === '/live-map')).toBe(true);
    for (const raw of urls) {
      const url = new URL(raw);
      expect(decodeURIComponent(url.pathname + url.search)).not.toMatch(/55\.12345|-2\.98765/);
    }
  } finally {
    await page.close();
  }
});
