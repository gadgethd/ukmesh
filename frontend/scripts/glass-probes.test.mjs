import assert from 'node:assert/strict';
import test from 'node:test';
import { chromium } from '@playwright/test';
import { browserLaunchOptions } from '../test/browserLane.ts';
import { journeys, mapProbe, pageProbe, performTask, ready } from './glass-probes.mjs';

test('the lab needs visible, usable content and an implemented action', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage();
    await page.setContent(`
      <section class="radio-guides"><section class="document-body"><h2 hidden>Guide</h2><p>First step</p></section></section>
      <div class="archive-weather" aria-busy="true">
        <div class="conditions-readings" hidden>20 mph</div><p class="weather-source">Modelled conditions</p>
      </div>
      <div class="oh-total"><b>—</b></div>
      <div class="oh-time-controls"><input type="range" aria-valuetext="13:00 UTC"></div>
      <div class="tropo-map" data-frame="no-webgl" hidden></div>
      <div class="forecast-plot"><input type="range"></div>
    `);
    const probe = route => page.evaluate(pageProbe, { selector: journeys[route].ready, task: journeys[route].task });
    for (const route of ['/docs','/repeater','/']) assert.equal(await probe(route), false);
    await page.locator('.archive-weather').evaluate(element => element.setAttribute('aria-busy','false'));
    assert.equal(await probe('/repeater'), false);
    await page.evaluate(() => {
      document.querySelector('h2').hidden = false;
      document.querySelector('.conditions-readings').hidden = false;
      document.querySelector('.oh-total b').textContent = '0';
    });
    for (const route of ['/docs','/repeater','/']) assert.ok(await probe(route));
    const row = {};
    page.setDefaultTimeout(2000);
    await ready(page, journeys['/tropo'], row);
    assert.equal(row.state, 'no-webgl');
    assert.equal(row.content, undefined);
    await assert.rejects(performTask(page, 'unknown'), /No action check/);
  } finally { await browser.close(); }
});

test('a settled canvas and an invisible hit target are insufficient evidence', async () => {
  let checks = 0;
  const container = {dataset: { mapState:'ready', basemapState:'healthy' }, closest: () => container};
  const map = {
    getContainer: () => container,
    getCanvas: () => ({clientWidth: 400, clientHeight: 300, checkVisibility: () => true}),
    isStyleLoaded: () => true, areTilesLoaded: () => true, loaded: () => true,
    isSourceLoaded: () => true, getSource: () => ({}), getLayer: () => true,
    queryRenderedFeatures: (_, { layers }) => {
      assert.deepEqual(layers, ['region-repeater']);
      if (++checks === 2) container.dataset.mapState = 'failed';
      return [];
    },
  };
  const blank = await mapProbe(map, 'region-repeaters');
  assert.equal(blank.state, 'failed');
  assert.equal(blank.content, undefined);
  assert.equal(blank.complete, undefined);
  container.dataset.mapState = 'ready';
  container.dataset.basemapState = 'fallback';
  map.queryRenderedFeatures = () => [{}];
  const outline = await mapProbe(map, 'region-repeaters');
  assert.ok(outline.content);
  assert.equal(outline.state, 'fallback');
  assert.equal(outline.complete, undefined);
  container.dataset.basemapState = 'healthy';
  const drawn = await mapProbe(map, 'region-repeaters');
  assert.ok(drawn.complete >= drawn.content);
});
