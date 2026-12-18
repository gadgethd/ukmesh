import assert from 'node:assert/strict';
import test from 'node:test';
import { chromium } from '@playwright/test';
import { browserLaunchOptions } from '../test/browserLane.ts';
import { journeys, mapProbe, pageProbe, performTask, ready, scopeRendered, zoomRendered } from './glass-probes.mjs';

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

test('a changed URL or saved zoom cannot stand in for a newly rendered map', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage();
    await page.route('**/*', route => route.fulfill({ contentType: 'text/html', body: `
      <select aria-label="Filter by region"><option value="example">Example</option></select>
      <div class="mesh-regions"><div class="atlas-stats"><strong>40 packets</strong><strong>2 of 2</strong></div></div>
      <canvas></canvas>
      <div id="liveMap" style="width:200px;height:100px">
        <div class="leaflet-tile-pane"><div class="leaflet-tile-container">
          <img class="leaflet-tile-loaded" width="32" height="32"
            src="data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==">
        </div></div>
      </div>` }));
    await page.goto('https://lab.invalid/regions?region=example');
    const map = await page.evaluateHandle(() => ({
      getCanvas: () => document.querySelector('canvas'),
      getLayer: () => true, isSourceLoaded: () => true,
      shape: {properties:{region:'example', selected:false, packets:40, members:2}},
      points: [{properties:{node_id:'A'}}, {properties:{node_id:'A'}}],
      queryRenderedFeatures({layers}) { return layers[0] === 'region-repeater' ? this.points : [this.shape]; },
    }));
    const scope = () => page.evaluate(scopeRendered, { map, value:'example' });
    assert.equal(await scope(), false);
    await map.evaluate(map => { map.shape.properties.selected = true; });
    assert.equal(await scope(), false); // Duplicate tile features are one area.
    await map.evaluate(map => { map.points.push({properties:{node_id:'B'}}); });
    assert.equal(await scope(), true);
    await page.evaluate(() => history.replaceState(null, '', '?region=other'));
    assert.equal(await scope(), false);
    await map.dispose();

    const previous = await page.evaluateHandle(() => {
      localStorage.setItem('live-map-view', JSON.stringify({zoom:6}));
      return {zoom:5, levels:new Set(document.querySelectorAll('.leaflet-tile-container'))};
    });
    const zoom = () => page.evaluate(zoomRendered, previous);
    assert.equal(await zoom(), false); // Old tiles remain even after moveend.
    await page.evaluate(async () => {
      const level = document.querySelector('.leaflet-tile-container');
      const replacement = level.cloneNode(true);
      replacement.style.transform = 'translateX(500px)';
      level.after(replacement);
      await replacement.querySelector('img').decode();
    });
    assert.equal(await zoom(), false);
    await page.locator('.leaflet-tile-container').last().evaluate(level => { level.style.transform = 'scale(2)'; });
    assert.equal(await zoom(), false);
    await page.locator('.leaflet-tile-container').last().evaluate(level => { level.style.transform = 'none'; });
    assert.equal(await zoom(), true);
    await previous.dispose();
  } finally { await browser.close(); }
});
