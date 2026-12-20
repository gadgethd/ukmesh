import assert from 'node:assert/strict';
import { chromium, expect as check } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import { mapHandle } from '../../test/browserMapHandle.js';
import { regions } from './ukmesh/archivedRegions.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4173');
const expect = check.configure({ timeout:15_000 });
const archive = regions.some(region => region.name === 'sco');

browserTest('Regions keeps scope counts, filtered points and layers consistent through Reset and Back', {timeout:90_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({serviceWorkers:'block', reducedMotion:'reduce'});
    const errors: string[] = [];
    page.on('pageerror',error => errors.push(error.message));
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1','1'));
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.pathname === '/planet') return route.fulfill({json:{
        tilejson:'3.0.0', tiles:['https://tiles.openfreemap.org/{z}/{x}/{y}.pbf'],
      }});
      if (url.origin !== origin) return route.fulfill({status:204});
      if (url.pathname === '/api/runtime-config') return route.fulfill({json:{
        version:1, packetArcs:false, heatmap:false, privacyGeneration:1, refreshAfterSeconds:300,
      }});
      if (url.pathname.startsWith('/api/')) return route.fulfill({json:{}});
      return route.continue();
    });
    await page.goto(origin + '/regions',{waitUntil:'domcontentloaded'});
    const scope = page.getByLabel('Filter by region');
    const status = page.getByLabel('Traffic status');
    const role = page.getByLabel('Relay role');
    const shapes = page.getByLabel('Region shapes');
    const areas = page.getByLabel('Relay areas',{exact:true});
    const summary = page.locator('.mesh-regions .atlas-stats strong');
    const reset = page.getByRole('button',{name:'Reset filters'});
    const show = page.getByRole('button',{name:'Show layers'});
    const first = archive ? 'sco' : 'example';
    const second = archive ? 'eng-ne' : '';
    await scope.selectOption(first);
    await status.selectOption(archive ? 'scoped' : 'both');
    // Controlled inputs update when React Router commits the new query.
    await shapes.click();
    await expect(shapes).not.toBeChecked();
    await expect(summary).toHaveText(archive ? ['1,223 packets','30 of 34'] : ['40 packets','16 of 16']);
    await expect(page.getByText('Observed relay areas',{exact:true})).toBeVisible();
    await expect(page.locator('.mesh-regions canvas')).toBeVisible();
    const map = await mapHandle(page);
    const visibleAreas = () => map.evaluate(map => map.getLayer('region-repeater') ?
      new Set(map.queryRenderedFeatures({layers:['region-repeater']}).map(f => f.properties['node_id'])).size : -1);
    await expect.poll(visibleAreas).toBe(archive ? 30 : 16);
    const before = page.url();
    await scope.selectOption(second);
    const after = page.url();
    assert.notEqual(after,before);
    await expect(status).toHaveValue(archive ? 'scoped' : 'both');
    await expect(shapes).not.toBeChecked();
    await expect(areas).toBeChecked();
    await expect(summary).toHaveText(archive ? ['474 packets','30 of 36'] : ['40 packets','16 of 16']);
    await expect.poll(() => map.evaluate(map => map.getLayoutProperty('region-areas-fill','visibility'))).toBe('none');
    await reset.click();
    await expect(scope).toHaveValue('');
    await expect(status).toHaveValue('all');
    await expect(shapes).toBeChecked();
    await page.goBack();
    await expect(page).toHaveURL(after);
    await expect(shapes).not.toBeChecked();
    await page.goBack();
    await expect(page).toHaveURL(before);
    await expect(scope).toHaveValue(first);
    await areas.click();
    await expect(areas).not.toBeChecked();
    await expect(show).toBeVisible();
    await expect.poll(visibleAreas).toBe(0);
    await show.click();
    await expect(shapes).toBeChecked();
    await expect(areas).toBeChecked();
    await expect.poll(visibleAreas).toBe(archive ? 30 : 16);
    await reset.click();
    await role.selectOption('all');
    await status.selectOption('other');
    await scope.selectOption(first);
    await expect(role).toHaveValue('members');
    await expect(status).toHaveValue('all');
    await expect(page.getByText(/Unscoped only requires/)).toBeVisible();
    if (archive) {
      for (const [name,count,total] of [['wls',5,4],['sheffield',1,5]] as const) {
        await scope.selectOption(name);
        await expect(summary).toHaveText([total + ' packets', count + ' of ' + count]);
        await expect(page.getByText('Too little nearby evidence for an outline.')).toBeVisible();
        await expect.poll(visibleAreas).toBe(count);
        await expect.poll(() => map.evaluate(map => map.queryRenderedFeatures({layers:['region-areas-fill']}).length)).toBe(0);
      }
      await areas.click();
      await expect(areas).not.toBeChecked();
      await expect(show).toBeVisible();
      await show.click();
    }
    await page.setViewportSize({width:320,height:720});
    const key = page.locator('.regional-key');
    await expect(key).toBeVisible();
    await expect.poll(() => key.evaluate(el => {
      const plot = document.querySelector('.regions-page__map > .embedded-map')!;
      return el.getBoundingClientRect().top - plot.getBoundingClientRect().bottom;
    }), {message:'A wrapped map credit must leave the relay key visible'}).toBeGreaterThanOrEqual(-1);
    assert.ok(await key.evaluate(el => el.scrollWidth <= el.clientWidth));
    await expect(page.locator('.mesh-regions .atlas-rail details')).toHaveCount(0);
    await reset.click();
    await role.selectOption('shared');
    await expect(summary).toHaveText(archive ? ['3,307 packets', '43 of 66'] : ['40 packets', '0 of 16']);
    const ranking = page.locator('.mesh-regions .atlas-ranking');
    await expect(ranking.getByRole('button')).toHaveCount(regions.length);
    assert.ok(await ranking.evaluate(el => el.scrollHeight <= el.clientHeight), 'All regions scroll with the page on mobile');
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth));
    await expect(page.locator('.maplibregl-ctrl-zoom-in')).toHaveCount(1);
    await map.dispose();
    assert.deepEqual(errors,[]);
  } finally { await browser.close(); }
});
