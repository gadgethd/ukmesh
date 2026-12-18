import { mapHandle } from '../test/browserMapHandle.ts';

// Names are fixed here. No identifiers, names from results, search terms or
// visited URLs are copied into a report. The example is an additional route.
export const journeys = {
  '/': {control: '.home-finder input', ready: '.oh-time-controls input[type=range]', task: 'hour'},
  '/live-map': {frame: '#liveMap.leaflet-container', task: 'zoom'},
  '/feed': {frame: '.ukmesh-feed-panel input'},
  '/feed/packets': {frame: '[role=toolbar] button', task: 'packets'},
  '/repeater': {control: '#find-site', ready: '.archive-weather[aria-busy=false] .weather-source', task: 'match'},
  '/regions': {control: '[aria-label="Filter by region"]', source: 'region-repeaters', task: 'scope'},
  '/topology': {control: '.atlas-search', source: 'topology-links', task: 'route'},
  '/install': {ready: '.companion-task li:nth-child(3) h3'},
  '/flash': {ready: '.mcrs-page a[href*="link-repeater"]'},
  '/health-check': {frame: '#command-center #new-session-button'},
  '/docs': {ready: '.radio-guides .document-body h2', task: 'guide'},
  '/hopreach': {frame: '#plan-toggle'},
  '/stats': {ready: '.analysis-readouts dd', task: 'statistics'},
  '/tropo': {control: '.forecast-plot input[type=range]', source: 'tropo', task: 'forecast'},
  '/companion': {ready: '.companion-page .radio-ranks li'},
  '/spam': {ready: '.sm-page .analysis-status time[datetime]'},
  '/spam?example=incident': {control: '.scenario .scenario-badge', source:'example-reports'},
  '/login': {ready: '.owner-preview-button'},
  '/login?view=preview': {ready: '.owner-priority .owner-report-time'},
  '/contact': {ready: '.ref-detail button'},
  '/open-source': {ready: '.lib-grid .lib-card', task: 'filter'},
  '/privacy': {ready: '.document-body #topic-5'},
};
export const budgets = { '/': 2000, '/repeater': 3000, '/regions': 3500, '/topology': 3500 };

// Evaluated in the document. A hidden title, a busy placeholder and a
// successful HTTP response with an empty app shell are not useful content.
export function pageProbe({selector, frame, task, control}) {
  const doc = frame ? document.querySelector('iframe.site-tool-frame')?.contentDocument : document;
  if (!doc?.body) return false;
  function visible(element) {
    if (!element || element.closest('[hidden],[inert],[aria-hidden="true"],[aria-disabled="true"]') || element.disabled) return false;
    const box = element.getBoundingClientRect();
    return box.width > 1 && box.height > 1 && element.checkVisibility({opacityProperty:true, visibilityProperty:true});
  }
  const match = [...doc.querySelectorAll(selector)].find(visible);
  if (!match) return false;
  if (!control) {
    const total = doc.querySelector('.oh-total b');
    const readings = doc.querySelector('.conditions-readings');
    if (task === 'hour' && (!match.getAttribute('aria-valuetext')?.includes('UTC') ||
        !visible(total) || !/[0-9]/.test(total.textContent))) return false;
    if (task === 'match' && (!match.textContent.includes('Modelled conditions') ||
        !visible(readings) || !/[0-9]/.test(readings.innerText))) return false;
    if (task === 'statistics' && !/[0-9]/.test(match.textContent)) return false;
    if (task === 'guide' && (!match.textContent.trim() || !visible(match.closest('section')?.querySelector('p')))) return false;
    if (task === 'zoom' && ![...match.querySelectorAll('.leaflet-tile-pane img.leaflet-tile-loaded')]
      .some(tile => tile.naturalWidth > 0 && visible(tile))) return false;
    if (task === 'packets' && !visible(doc.querySelector('[data-testid^="packet-item-"]')) &&
        !doc.body.innerText.includes('No matching packets loaded.')) return false;
  }
  return Math.round(performance.now());
}

async function timestamp(page, journey, control = false) {
  const selector = control ? journey.control : journey.ready || journey.frame;
  const result = await page.waitForFunction(pageProbe, {
    selector, frame: !!journey.frame, task: journey.task, control,
  }, { polling: 40 });
  return result.jsonValue();
}

// Observe the real renderer. MapLibre can create a canvas while its source,
// geometry or raster is missing. Query the archive layer independently from
// the tiles so a slow basemap cannot be mistaken for a slow list.
export async function mapProbe(map, source) {
  const now = () => Math.round(performance.now());
  const result = {};
  const isForecast = source === 'tropo';
  const container = map.getContainer();
  const parent = isForecast ? container : container.closest('[data-map-state]');
  const foreground = {
    'region-repeaters': ['region-repeater'],
    'topology-links': ['topology-links', 'topology-links-limited'],
    'example-reports': ['example-zones'],
  }[source];
  while (now() < 25_000) {
    const state = isForecast ? parent.dataset.frame : parent.dataset.mapState;
    const base = isForecast ? parent.dataset.basemap : parent.dataset.basemapState;
    const refresh = isForecast ? parent.closest('.forecast-view')?.dataset.refresh : null;
    result.basemap = base;
    if (refresh) result.refresh = refresh;
    if (['no-webgl', 'empty', 'failed'].includes(state) || base === 'failed') {
      result.state = base === 'failed' ? 'basemap-failed' : state;
      break;
    }
    const data = map.getSource(source);
    if (data) {
      result.source ??= now();
      const settled = ['ready','healthy','fallback'].includes(base) && map.loaded() &&
        map.isStyleLoaded() && map.areTilesLoaded() && refresh !== 'checking';
      const canvas = map.getCanvas();
      if (state === 'ready' && (!result.content || settled) && map.isSourceLoaded(source) &&
        canvas.clientWidth > 1 && canvas.clientHeight > 1 &&
        canvas.checkVisibility({ opacityProperty: true, visibilityProperty: true })) {
        const layers = foreground?.filter(layer => map.getLayer(layer));
        const rendered = isForecast ? map.getLayer('tropo') && data.texture && data.loaded() :
          layers?.length && map.queryRenderedFeatures(undefined, { layers }).length > 0;
        if (rendered) {
          result.content ??= now();
          if (settled) {
            if (refresh && refresh !== 'ready') result.state = 'saved-forecast';
            else if (base === 'fallback') result.state = 'fallback';
            else result.complete = now();
            break;
          }
        }
      }
    }
    await new Promise(resolve => setTimeout(resolve, 65));
  }
  return result;
}

export async function ready(page, journey, row) {
  if (journey.control) row.firstControl = await timestamp(page, journey, true);
  if (journey.source) {
    const root = journey.source === 'example-reports' ? '.scenario' : 'body';
    const host = page.locator(root);
    await host.locator('.maplibregl-map canvas, [data-map-state=no-webgl], [data-frame=no-webgl], [data-map-state=failed], [data-frame=failed], [data-map-state=empty], [data-basemap=unavailable], [data-basemap=failed]').first().waitFor({state:'attached'});
    const state = await host.evaluate(element =>
      element.querySelector('[data-basemap=unavailable], [data-basemap=failed]') ? 'failed' :
        element.querySelector('[data-map-state]')?.dataset.mapState ?? element.querySelector('.tropo-map')?.dataset.frame);
    if (['failed', 'empty', 'no-webgl'].includes(state)) {
      row.state = state;
      return;
    }
    const handle = await mapHandle(page, root + ' .maplibregl-map');
    try { Object.assign(row, await handle.evaluate(mapProbe, journey.source)); }
    finally { await handle.dispose(); }
  } else {
    row.content = await timestamp(page, journey);
  }
}

async function stepRange(page, selector) {
  const slider = page.locator(selector);
  const old = await slider.getAttribute('aria-valuetext');
  const last = await slider.evaluate(input => input.value === input.max);
  await slider.press(last ? 'ArrowLeft' : 'ArrowRight');
  await page.waitForFunction(({selector, old}) => {
    const label = document.querySelector(selector)?.getAttribute('aria-valuetext');
    return label && label !== old && label.includes('UTC');
  }, { selector, old });
}

// The archive's first scope and the clean-checkout example both have a
// footprint. The example keeps the same totals when selected, so verify the
// rendered selected geometry as well as the unique points and the readout.
export function scopeRendered({map, value}) {
  if (new URLSearchParams(location.search).get('region') !== value ||
      document.querySelector('[aria-label="Filter by region"]')?.value !== value ||
      !map.getLayer('region-areas-fill') || !map.getLayer('region-repeater') ||
      !map.isSourceLoaded('region-areas') || !map.isSourceLoaded('region-repeaters') ||
      !map.getCanvas().checkVisibility({opacityProperty:true, visibilityProperty:true})) return false;
  const shapes = map.queryRenderedFeatures({layers:['region-areas-fill']});
  if (!shapes.length || !shapes.every(({properties}) =>
    properties.region === value && properties.selected === true)) return false;
  const {members, packets} = shapes[0].properties;
  const points = map.queryRenderedFeatures({layers:['region-repeater']});
  const count = new Set(points.map(point => point.properties.node_id)).size;
  const [total, areas] = document.querySelectorAll('.mesh-regions .atlas-stats strong');
  const format = new Intl.NumberFormat('en-GB').format;
  return count > 0 && count === members && total?.innerText === format(packets) + ' packets' &&
    areas?.innerText === format(count) + ' of ' + format(members);
}

// Leaflet retains scaled tiles from the previous zoom while the new layer
// downloads. The saved zoom changes on moveend, before those tiles arrive.
export function zoomRendered(before) {
  const zoom = JSON.parse(localStorage.getItem('live-map-view') || '{}').zoom;
  if (!Number.isFinite(zoom) || (before.zoom != null && zoom <= before.zoom)) return false;
  const map = document.querySelector('#liveMap');
  const bounds = map.getBoundingClientRect();
  return [...map.querySelectorAll('.leaflet-tile-pane img.leaflet-tile-loaded')].some(tile => {
    const level = tile.closest('.leaflet-tile-container');
    if (!level || before.levels.has(level) || !tile.complete || !tile.naturalWidth ||
        !tile.checkVisibility({opacityProperty:true, visibilityProperty:true})) return false;
    const box = tile.getBoundingClientRect();
    return box.width === tile.offsetWidth && box.height === tile.offsetHeight &&
      box.right > bounds.left && box.left < bounds.right && box.bottom > bounds.top && box.top < bounds.bottom;
  });
}

export async function performTask(page, task) {
  const frame = page.frameLocator('.site-tool-frame');
  switch (task) {
    case 'hour': return stepRange(page, '.oh-time-controls input');
    case 'statistics': {
      const choice = page.getByLabel('Statistics source');
      await choice.selectOption('archive');
      await page.locator('.analysis-history .analysis-plot[aria-valuemax="24"]').waitFor();
      await page.waitForFunction(() => document.querySelectorAll('.analysis-history .analysis-plot > [data-active]').length === 24);
      return;
    }
    case 'forecast':
      await stepRange(page, '.forecast-plot input[type=range]');
      await page.locator('.tropo-map[data-frame=ready]').waitFor();
      return;
    case 'guide':
      await page.getByRole('searchbox', {name:'Search radio guides'}).fill('Repeater placement');
      await page.locator('.guide-results button').filter({hasText:'Repeater placement'}).first().click();
      await page.locator('.document-body h2:visible').filter({hasText:'Repeater placement'}).waitFor();
      return;
    case 'route': {
      const link = page.locator('.topology-result').first();
      const hash = await link.getAttribute('href');
      await link.click();
      await page.locator('.topology-selected h3').waitFor();
      await page.locator('.topology-result').first().waitFor();
      if (new URL(page.url()).hash !== new URL(hash, page.url()).hash) throw new Error('Unexpected route');
      return;
    }
    case 'match': {
      // Select an existing entry without storing or printing its name.
      const entry = page.locator('#archive-results a[href*="record="]:not([aria-current])').first();
      const { label, href } = await entry.evaluate(link => ({
        label: link.querySelector('span')?.textContent?.trim(), href: link.getAttribute('href'),
      }));
      if (!label) throw new Error('Directory unavailable');
      await page.locator('#find-site').fill(label);
      await page.locator('#archive-results a[href="'+href+'"]').click();
      await page.waitForFunction(({label, href}) => location.pathname + location.search === href &&
        document.querySelector('.archive-detail h2')?.textContent === label, {label, href});
      return;
    }
    case 'scope': {
      const select = page.getByLabel('Filter by region');
      const value = await select.locator('option').nth(1).getAttribute('value');
      await select.selectOption(value);
      const map = await mapHandle(page);
      try { await page.waitForFunction(scopeRendered, { map, value }, { polling: 50 }); }
      finally { await map.dispose(); }
      return;
    }
    case 'filter':
      await page.getByRole('searchbox', {name:'Search projects'}).fill('MQTT.js');
      await page.locator('.lib-card:visible').filter({hasText:'MQTT.js'}).first().waitFor();
      await page.locator('.lib-card:visible').filter({hasNotText:'MQTT.js'}).first().waitFor({state:'hidden'});
      return;
    case 'zoom': {
      const doc = await (await page.locator('iframe.site-tool-frame').elementHandle()).contentFrame();
      const previous = await doc.evaluateHandle(() => ({
        zoom: JSON.parse(localStorage.getItem('live-map-view') || '{}').zoom,
        levels: new Set(document.querySelectorAll('#liveMap .leaflet-tile-container')),
      }));
      try {
        await frame.locator('#liveMap .leaflet-control-zoom-in').click();
        await doc.waitForFunction(zoomRendered, previous);
      } finally { await previous.dispose(); }
      return;
    }
    case 'packets': {
      const packet = frame.locator('[data-testid^="packet-item-"]').first();
      if (await packet.isVisible()) {
        await packet.locator('button[aria-expanded]:visible,[tabindex="0"][aria-pressed]:visible').first().click();
        const detail = frame.locator('[data-testid="packet-expansion"] [data-testid="observation-scroller"]');
        await detail.locator('tbody tr[aria-selected], .border-l-2 .truncate').first().waitFor();
        return 'detail';
      }
      const mobile = frame.getByRole('button', {name:/^Filters/}).first();
      if (await mobile.isVisible()) await mobile.click();
      await frame.getByRole('button', {name:/^Types/}).first().click();
      await frame.locator('[role=listbox] [role=option]').first().waitFor();
      await page.keyboard.press('Escape');
      return 'empty-filter';
    }
    default: throw new Error('No action check for this task');
  }
}
