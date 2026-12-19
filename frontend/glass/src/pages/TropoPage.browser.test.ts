import { existsSync, readFileSync } from 'node:fs';
import { chromium, expect as baseExpect, type Page } from '@playwright/test';
import type { ImageSource } from 'maplibre-gl';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import { mapHandle } from '../../test/browserMapHandle.js';
import bundled from './ukmesh/weather/index.json';
import { formatValid } from './tropoModel.js';
import { PLAY_INTERVAL_MS } from './forecastTimeline.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4173');
const expect = baseExpect.configure({ timeout: 15_000 });

async function mockForecast(page: Page) {
  const sample = new URL('./ukmesh/weather/' + bundled.steps[0].file.split('/').pop(), import.meta.url);
  // A clean checkout has the manifest only. Return a real decodable PNG on
  // the mock HTTP route, without adding archived rasters to the application.
  const raster = existsSync(sample) ? readFileSync(sample) : Buffer.from(
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=', 'base64');
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/planet') return route.fulfill({ json: {
      tilejson: '3.0.0', tiles: ['https://tiles.openfreemap.org/{z}/{x}/{y}.pbf'],
    } });
    if (url.origin !== origin) return route.fulfill({ status: 204 });
    if (url.pathname === '/tropo/data/index.json') return route.fulfill({ json: bundled });
    if (url.pathname.startsWith('/api/')) {
      return route.fulfill({ json: {} });
    }
    if (url.pathname.startsWith('/tropo/data/')) return route.fulfill({ contentType:'image/png', body:raster });
    return route.continue();
  });
}

browserTest('forecast controls stay separate on touch screens and refit after a zoom', { timeout: 60_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({
      hasTouch: true, isMobile: true, viewport: { width: 390, height: 844 }, serviceWorkers: 'block',
    });
    await mockForecast(page);

    // The timeline must be available even on a slow renderer download.
    let release!: () => void;
    const renderer = new Promise<void>(resolve => { release = resolve; });
    const chunk = /\/TropoMap-[\w-]+\.js$/;
    await page.route(chunk, async route => { await renderer; await route.fallback(); });
    try {
      await Promise.all([page.waitForRequest(chunk), page.goto(origin + '/tropo', { waitUntil: 'domcontentloaded' })]);
      const slider = page.getByRole('slider', { name: 'Forecast time' });
      await expect(slider).toBeVisible({ timeout: 15_000 });
      await slider.fill('21');
      await expect(page.getByText('Loading forecast map…')).toBeVisible();
      await expect(page.locator('.forecast-scene canvas')).toHaveCount(0);
    } finally {
      release();
    }
    const reset = page.getByRole('button', { name: 'Fit UK' });
    const legend = page.locator('.forecast-key details');
    const zoom = page.locator('.forecast-scene .maplibregl-ctrl-zoom-in');
    await expect(reset).toBeVisible({ timeout: 20_000 });
    await expect(page.locator('.forecast-time time')).toHaveAttribute('datetime', bundled.steps[20].valid);
    const map = await mapHandle(page);
    const readZoom = () => map.evaluate(value => value.getZoom());
    await expect.poll(readZoom).not.toEqual(5);
    const original = await readZoom();
    await zoom.tap();
    await expect.poll(readZoom).toBeGreaterThan(original + 0.9);
    await reset.tap();
    await expect.poll(readZoom).toBeCloseTo(original);

    for (const [width, height] of [[390, 844], [1024, 768], [844, 390], [320, 700]] as const) {
      await page.setViewportSize({ width, height });
      await expect(legend, `legend for ${width} × ${height}`).toHaveJSProperty('open', width > 900 && height > 620);
      const group = await page.locator('.forecast-scene .maplibregl-ctrl-group').boundingBox();
      const button = await reset.boundingBox();
      expect(button!.y).toBeGreaterThan(group!.y + group!.height);
      expect(button!.x + button!.width).toBeCloseTo(group!.x + group!.width);
      expect(button!.height).toBeGreaterThanOrEqual(44);
      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
    }
  } finally {
    await browser.close();
  }
});

// Reproduce a 12Z → 18Z replacement while somebody is using the earlier run.
// Offset the test clock from the bundled run so the suite works after an archive refresh.
const stamp = (hours: number) => new Date(Date.parse(bundled.run) + hours * 3_600_000).toISOString();
const newer = {
  ...bundled, run: stamp(6), generated_at: stamp(11), cycle: 'new cycle',
  steps: bundled.steps.map((step, index) => ({
    ...step, valid: stamp(6 + index * 3), file: 'forecast-new/step-' + index + '.png',
    max_index: index === 3 ? 21.7 : index === 8 ? 21.4 : 10,
  })),
};

browserTest('a republished cycle uses its own layer through slow basemap tiles and a retry', { timeout: 90_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  let release!: () => void;
  const delayed = new Promise<void>(resolve => { release = resolve; });
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    await page.clock.setFixedTime(new Date(stamp(29.7)));
    await mockForecast(page);
    // The worker reuses file names under a new immutable directory. A lookup
    // by model cycle and basename alone would silently draw the bundled PNG.
    const corrected = {
      ...bundled, generated_at: new Date(Date.parse(bundled.generated_at) + 60_000).toISOString(),
      steps: bundled.steps.map((step, index) => ({
        ...step, max_index: index === 12 ? 38.7 : step.max_index,
        file: 'forecast-corrected/' + step.file.split('/').pop(),
      })),
    };
    await page.route('**/tropo/data/index.json', route => route.fulfill({ json: corrected }));
    await page.route('**/planet', async route => {
      await delayed;
      await route.fulfill({ status: 503 });
    });
    await page.route('**/tropo/data/' + corrected.steps[13].file, route => route.fulfill({ status: 503 }), { times: 1 });
    await Promise.all([
      page.waitForRequest('**/planet'),
      page.goto(origin + '/tropo', { waitUntil: 'domcontentloaded' }),
    ]);
    const slider = page.getByRole('slider', { name: 'Forecast time' });
    const panel = page.locator('.tropo-map');
    await expect(page.locator('.forecast-view')).toHaveAttribute('data-refresh', 'ready');
    await expect(panel).toHaveAttribute('data-basemap', 'loading');
    await slider.fill('13');
    const chosen = page.locator('.forecast-time time');
    await expect(chosen).toHaveAttribute('datetime', corrected.steps[12].valid);
    await expect(page.locator('.forecast-index strong')).toContainText('38.7');
    release();
    // A missing vector tile manifest must recover to the bundled coastline.
    await expect(panel).toHaveAttribute('data-basemap', 'fallback', { timeout: 20_000 });
    await expect(panel).toHaveAttribute('data-frame', 'ready', { timeout: 15_000 });
    const map = await mapHandle(page);
    const drawn = () => map.evaluate(m => {
      const source = m.getSource<ImageSource>('tropo');
      return source?.loaded() && source.image && source.texture && m.getLayoutProperty('tropo', 'visibility') !== 'none'
        ? source.url : '';
    });
    await expect.poll(drawn).toContain('/tropo/data/' + corrected.steps[12].file);
    await expect(chosen).toHaveAttribute('datetime', corrected.steps[12].valid);
    await slider.press('ArrowRight');
    await expect(panel).toHaveAttribute('data-frame', 'failed');
    await expect(chosen).toHaveAttribute('datetime', corrected.steps[13].valid);
    expect(await map.evaluate(m => m.getLayoutProperty('tropo', 'visibility'))).toBe('none');
    await page.getByRole('button', { name: 'Retry layer' }).click();
    await expect(panel).toHaveAttribute('data-frame', 'ready');
    await expect.poll(drawn).toContain('/tropo/data/' + corrected.steps[13].file);
    await expect(slider).toHaveValue('14');
  } finally {
    release();
    await browser.close();
  }
});

browserTest('failed and empty updates leave a usable timeline without WebGL and preserve UTC on retry', { timeout: 90_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({
      hasTouch: true, isMobile: true, viewport: { width: 320, height: 568 }, serviceWorkers: 'block',
    });
    await page.clock.setFixedTime(new Date(stamp(720)));
    await mockForecast(page);
    const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.addInitScript(() => {
      const original = HTMLCanvasElement.prototype.getContext;
      Object.defineProperty(HTMLCanvasElement.prototype, 'getContext', {
        value(this: HTMLCanvasElement, type: string, ...params: unknown[]) {
          if (type.includes('webgl') && !sessionStorage.getItem('allow-webgl')) return null;
          return Reflect.apply(original, this, [type, ...params]);
        },
      });
    });
    let attempts = 0;
    await page.route('**/tropo/data/index.json', route => {
      attempts++;
      if (attempts === 1) return route.fulfill({ status: 503 });
      return route.fulfill({ json: attempts === 2 ? { steps: [] } : newer });
    });
    await page.goto(origin + '/tropo', { waitUntil: 'domcontentloaded' });
    const slider = page.getByRole('slider', { name: 'Forecast time' });
    const retry = page.getByRole('button', { name: 'Retry update' });
    const panel = page.locator('.tropo-map');
    await expect(panel).toHaveAttribute('data-basemap', 'no-webgl', { timeout: 20_000 });
    await expect(page.locator('.forecast-map-state')).toContainText('WebGL');
    await expect(page.getByText('Forecast expired')).toBeVisible();
    await expect(page.locator('.forecast-update')).toContainText('Update failed');
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
    await slider.fill('21');
    await retry.tap();
    await expect(page.locator('.forecast-update')).toContainText('No new frames');
    await expect(slider).toHaveValue('21');
    await retry.tap();
    await expect(slider).toHaveValue('19');
    await expect(page.locator('.forecast-time time')).toHaveText(formatValid(bundled.steps[20].valid));
    await page.evaluate(() => sessionStorage.setItem('allow-webgl', '1'));
    await page.getByRole('button', { name: 'Retry map' }).tap();
    await expect(panel).toHaveAttribute('data-frame', 'ready', { timeout: 20_000 });
    await expect(slider).toHaveValue('19');
    expect(attempts).toBe(3);
    expect(errors).toEqual([]);
  } finally {
    await browser.close();
  }
});

async function holdNewerForecast(page: Page) {
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  await page.route('**/tropo/data/index.json', async route => {
    await held;
    await route.fulfill({ json: newer });
  });
  return release;
}

browserTest('a delayed model keeps the selected frame, camera and opacity on desktop and touch', { timeout: 120_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    for (const width of [390, 1440]) {
      const mobile = width === 390;
      const page = await browser.newPage({
        viewport: { width, height: mobile ? 844 : 900 }, hasTouch: mobile, isMobile: mobile, serviceWorkers: 'block',
      });
      await page.clock.setFixedTime(new Date(stamp(29.7)));
      await mockForecast(page);
      await page.goto(origin + '/tropo', { waitUntil: 'domcontentloaded' });
      await expect(page.locator('.forecast-view')).toHaveAttribute('data-refresh', 'ready');
      const release = await holdNewerForecast(page);
      try {
        const slider = page.getByRole('slider', { name: 'Forecast time' });
        const opacity = page.getByRole('slider', { name: 'Overlay opacity' });
        await expect(slider).toBeVisible({ timeout: 15_000 });
        if (mobile) await page.locator('.forecast-key summary').tap();
        await opacity.fill('57');
        await expect(page.locator('.maplibregl-map')).toBeVisible({ timeout: 20_000 });
        const map = await mapHandle(page);
        const view = () => map.evaluate(m => [m.getZoom(), ...m.getCenter().toArray()]);
        await expect.poll(() => map.evaluate(m => m.getLayer('tropo') ? m.getPaintProperty('tropo', 'raster-opacity') : 0))
          .toBeCloseTo(.57);
        await map.evaluate(m => { m.jumpTo({ center: [-2, 55], zoom: 6.25 }); });
        const previous = await view();
        // Start the delayed request only after GPU setup. This leaves the
        // full network timeout for interacting with the older run.
        await Promise.all([
          page.waitForRequest('**/tropo/data/index.json'),
          page.getByRole('button', { name: 'Check for updates' }).click(),
        ]);
        await slider.fill('21');
        const chosen = formatValid(bundled.steps[20].valid);
        await expect(page.locator('.forecast-time time')).toHaveText(chosen);
        release();
        await expect(page.locator('.forecast-view footer')).toContainText('new cycle');
        await expect(page.locator('.forecast-time time')).toHaveText(chosen);
        await expect(slider).toHaveValue('19');
        await expect(slider).toHaveAttribute('aria-valuetext', chosen + ', UK land peak 10.0, Normal, frame 19 of 41');
        await expect(page.locator('.forecast-bar').nth(18)).toHaveAttribute('data-selected', 'true');
        await expect(page.locator('.forecast-view footer [role=status]')).toBeEmpty();
        await expect.poll(() => map.evaluate(m => (m.getSource('tropo') as { url?: string })?.url))
          .toContain('forecast-new/step-18.png');
        await expect(opacity).toHaveValue('57');
        const current = await view();
        previous.forEach((value, i) => expect(current[i]).toBeCloseTo(value, 5));

        // Inspect what Chromium exposes to assistive technology, including in touch mode.
        const session = await page.context().newCDPSession(page);
        const tree = await session.send('Accessibility.getFullAXTree');
        const node = tree.nodes.find(n => n.role?.value === 'slider' && n.name?.value === 'Forecast time');
        expect(node?.value?.value).toBe(19);
        expect(node?.description?.value).toContain(chosen);
        expect(node?.description?.value).toContain('UK land peak');
        expect(node?.description?.value).toContain('10.0');
        await session.detach();
        await expect(page.locator('.forecast-time')).toContainText('Stale forecast');
        await expect(page.locator('.forecast-tick')).toHaveText(['0', '40']);
        await expect(page.locator('.forecast-bar[data-past=true]')).toHaveCount(8);
        const run = page.getByRole('button', { name: /Run peak · past/ });
        const next = page.getByRole('button', { name: /Next peak/ });
        await run.click();
        await expect(slider).toHaveValue('4');
        await next.click();
        await expect(slider).toHaveValue('9');
        await expect(page.locator('.forecast-index strong')).toContainText('21.4');
        await slider.press('Tab');
        await expect(next).toBeFocused();
        if (mobile) {
          await page.getByRole('button', { name: 'Next forecast step' }).tap();
          await expect(slider).toHaveValue('10');
          await page.getByRole('button', { name: 'Previous forecast step' }).tap();
          await expect(slider).toHaveValue('9');
        }
      } finally {
        release();
        await page.close();
      }
    }
  } finally {
    await browser.close();
  }
});

browserTest('one time control reviews every frame and announces a missing timestamp on an expired run', { timeout: 60_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    await page.clock.setFixedTime(new Date(stamp(720)));
    // No WebGL work is needed to inspect all the frame choices.
    let render!: () => void;
    const held = new Promise<void>(resolve => { render = resolve; });
    await page.route(/\/TropoMap-[\w-]+\.js$/, async route => { await held; await route.fallback(); });
    await mockForecast(page);
    const release = await holdNewerForecast(page);
    await page.goto(origin + '/tropo', { waitUntil: 'domcontentloaded' });
    try {
      const slider = page.getByRole('slider', { name: 'Forecast time' });
      await expect(slider).toBeVisible({ timeout: 15_000 });
      await expect(page.getByText('Forecast expired')).toBeVisible();
      await expect(page.getByRole('button', { name: /Next peak/ })).toHaveCount(0);
      await expect(page.locator('.forecast-plot button')).toHaveCount(0);
      await slider.press('Home');
      // Release before traversing 41 frames. A slow test runner should not
      // turn the intentionally delayed response into a network timeout.
      release();
      const notice = page.locator('.forecast-view footer [role=status]');
      await expect(notice).toContainText('Showing ' + formatValid(newer.steps[0].valid));
      await expect(slider).toHaveValue('1');
      await expect(slider).toBeFocused();
      await slider.press('ArrowRight');
      await expect(notice).toBeEmpty();
      await slider.press('Home');
      for (const [i, frame] of newer.steps.entries()) {
        if (i) await slider.press('ArrowRight');
        await expect(slider).toHaveValue(String(i + 1));
        await expect(page.locator('.forecast-time time')).toHaveText(formatValid(frame.valid));
      }
      await slider.press('ArrowLeft');
      await expect(slider).toHaveValue('40');
      await slider.press('End');
      await expect(slider).toHaveValue('41');
      await expect(page.getByRole('button', { name: /Next peak/ })).toHaveCount(0);
      await expect(notice).toBeEmpty();
      for (const [key, direction, position] of [['ArrowLeft', 'Next', 41], ['ArrowRight', 'Previous', 1]] as const) {
        if (position === 1) await slider.press('Home');
        await slider.press(key);
        const button = page.getByRole('button', { name: direction + ' forecast step' });
        await button.press('Enter');
        await expect(button).toBeFocused();
        await expect(button).toBeDisabled();
        await page.keyboard.press('Enter');
        await expect(slider).toHaveValue(String(position));
        await expect(notice).toContainText(formatValid(newer.steps[position - 1].valid));
        await expect(notice).toContainText('UK land peak');
        await expect(notice).toContainText('frame ' + position + ' of 41');
      }
      await page.locator('.forecast-buttons .tropo-page__play').click();
      await expect(notice).toBeEmpty();
      await expect(slider).not.toHaveValue('1');
      await expect(notice).toBeEmpty();
    } finally {
      release();
      render();
    }
  } finally {
    await browser.close();
  }
});

// Synthetic images keep this check independent of both the current weather
// and the private DEV archive. At halfway the new centres are transparent in
// *both* source images, so a dissolve cannot satisfy the pixel assertions.
async function movingForecast(page: Page, fallback = false, start = 39) {
  await page.clock.install({ time: new Date(stamp(6 + (start - 1) * 3 + 1)) });
  await mockForecast(page);
  // Multi-step cases must not straddle the empty vector basemap timeout.
  if (fallback) await page.route('**/planet', route => route.fulfill({ status: 503 }));
  await page.route('**/tropo/data/index.json', route => route.fulfill({ json: newer }));
  const images = await page.evaluate(() => [0, 1].map(step => {
    const canvas = document.createElement('canvas');
    canvas.width = 512;
    canvas.height = 384;
    const ctx = canvas.getContext('2d')!;
    ctx.scale(4, 4);
    for (const [x, y] of [[42 + step * 8, 34], [82 - step * 8, 58], [58, 70], [64, 48]]) {
      const patch = ctx.createRadialGradient(x, y, 0, x, y, 3.9);
      patch.addColorStop(0, '#ff5030');
      patch.addColorStop(.48, '#ff5030');
      patch.addColorStop(1, '#ff503000');
      ctx.fillStyle = patch;
      ctx.fillRect(x - 4, y - 4, 8, 8);
    }
    return canvas.toDataURL().split(',')[1];
  }));
  for (const [i, image] of images.entries()) {
    await page.route('**/tropo/data/' + newer.steps[i + start].file,
      route => route.fulfill({ contentType: 'image/png', body: Buffer.from(image, 'base64') }));
  }
  await page.goto(origin + '/tropo', { waitUntil: 'domcontentloaded' });
  const panel = page.locator('.tropo-map');
  const slider = page.getByRole('slider', { name: 'Forecast time' });
  const play = page.locator('.tropo-page__play');
  await expect(page.locator('.forecast-view')).toHaveAttribute('data-refresh', 'ready');
  await expect(slider).toHaveValue(String(start + 1));
  if (fallback) await expect(panel).toHaveAttribute('data-basemap', 'fallback');
  await expect(panel).toHaveAttribute('data-frame', 'ready');
  return { panel, slider, play, map: await mapHandle(page), images };
}

browserTest('a late playback tick holds the prepared endpoint without repainting the basemap',
  { timeout: 60_000 }, async () => {
    const browser = await chromium.launch(browserLaunchOptions());
    try {
      const page = await browser.newPage({ serviceWorkers: 'block', reducedMotion: 'no-preference' });
      const { panel, slider, play, map, images } = await movingForecast(page, true, 38);
      await page.route('**/tropo/data/' + newer.steps[40].file,
        route => route.fulfill({ contentType: 'image/png', body: Buffer.from(images[0], 'base64') }));
      // Give the first warp time to finish before React selects the last
      // image. Only the last image should reach the expensive map source.
      const updates = await map.evaluateHandle((m, interval) => {
        let ticks = 0;
        window.setTimeout = new Proxy(window.setTimeout, {
          apply(set, target, args) {
            if (args[1] === interval && ++ticks === 2) args[1] *= 2;
            return Reflect.apply(set, target, args);
          },
        });
        const layer = m.getSource('tropo') as ImageSource;
        const frames: string[] = [];
        const update = layer.updateImage.bind(layer);
        layer.updateImage = options => {
          frames.push(layer.url);
          return update(options);
        };
        return { frames, get ticks() { return ticks; } };
      }, PLAY_INTERVAL_MS);
      await play.click();
      await expect(slider).toHaveValue('41');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      expect(await updates.evaluate(x => x.ticks)).toBe(2);
      expect(await updates.evaluate(x => x.frames)).toEqual(['/tropo/data/' + newer.steps[40].file]);
    } finally {
      await browser.close();
    }
  });

browserTest('replay waits for the first layer before warping to the second, even when the second arrives first',
  { timeout: 60_000 }, async () => {
    const browser = await chromium.launch(browserLaunchOptions());
    let release!: () => void;
    const delayed = new Promise<void>(resolve => { release = resolve; });
    try {
      const page = await browser.newPage({ serviceWorkers: 'block', reducedMotion: 'no-preference' });
      const { panel, slider, play, images } = await movingForecast(page, true);
      await slider.fill('41');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      await expect(play).toHaveText('Replay');
      for (const [i, image] of images.entries()) {
        await page.route('**/tropo/data/' + newer.steps[i].file, async route => {
          if (!i) await delayed;
          await route.fulfill({ contentType: 'image/png', body: Buffer.from(image, 'base64') });
        });
      }
      const states = await panel.evaluateHandle(element => {
        const log: string[] = [];
        const slider = document.querySelector<HTMLInputElement>('input[aria-label="Forecast time"]')!;
        new MutationObserver(() => log.push(slider.value + ':' + element.getAttribute('data-frame')))
          .observe(element, { attributes: true, attributeFilter: ['data-frame'] });
        return log;
      });
      const second = page.waitForResponse('**/tropo/data/' + newer.steps[1].file);
      await play.click();
      await second;
      await page.clock.runFor(1_200);
      expect(await slider.inputValue()).toBe('1');
      await expect(panel).toHaveAttribute('data-frame', 'loading');
      await expect(panel.locator('.tropo-motion')).toHaveCount(0);
      release();
      await expect.poll(() => states.jsonValue()).toContain('2:moving');
      await play.click();
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      expect(await states.jsonValue()).toContain('1:ready');
    } finally {
      release();
      await browser.close();
    }
  });

browserTest('playback warps two weather cells in opposite directions and settles on the exact final layer',
  { timeout: 60_000 }, async () => {
    const browser = await chromium.launch(browserLaunchOptions());
    let release!: () => void;
    const delayed = new Promise<void>(resolve => { release = resolve; });
    try {
      const page = await browser.newPage({
        viewport: { width: 1152, height: 810 }, serviceWorkers: 'block', reducedMotion: 'no-preference',
      });
      const { panel, slider, map, play } = await movingForecast(page, true);
      await page.getByRole('slider', { name: 'Overlay opacity' }).fill('78');
      const camera = () => map.evaluate(m => [m.getZoom(), ...m.getCenter().toArray()]);
      const initial = await camera();
      // Keep a fourth cell under a place name. Its projected centre must
      // leave room for the name without dimming the other three cells.
      await map.evaluate((m, bounds) => {
        const a = m.project([bounds.west, bounds.north]);
        const b = m.project([bounds.east, bounds.south]);
        const coordinates = m.unproject([(a.x + b.x) / 2, (a.y + b.y) / 2]).toArray();
        m.addSource('sample-town', { type: 'geojson', data: {
          type: 'Feature', properties: { name: 'Town' }, geometry: { type: 'Point', coordinates },
        } });
        m.addLayer({ id: 'towns', type: 'circle', source: 'sample-town' });
      }, newer.bounds);
      await expect.poll(() => map.evaluate(m => m.queryRenderedFeatures({ layers: ['towns'] }).length)).toBe(1);
      const samples = await map.evaluateHandle((m, bounds) => {
        const frames: number[][] = [];
        // WebGL can discard the drawing buffer after compositing. Inspect
        // the weather pixels immediately after each draw, before that point.
        const draw = WebGL2RenderingContext.prototype.drawArrays;
        WebGL2RenderingContext.prototype.drawArrays = function(mode, first, count) {
          draw.call(this, mode, first, count);
          const canvas = this.canvas;
          if (!(canvas instanceof HTMLCanvasElement) || !canvas.classList.contains('tropo-motion')) return;
          const pixel = new Uint8Array(4);
          const values = [[46, 34], [78, 58], [58, 70], [42, 34], [50, 34], [64, 48]].map(([x, y]) => {
            const px = Math.floor(x / 128 * canvas.width);
            const py = canvas.height - 1 - Math.floor(y / 96 * canvas.height);
            this.readPixels(px, py, 1, 1, this.RGBA, this.UNSIGNED_BYTE, pixel);
            return pixel[0];
          });
          const rect = canvas.getBoundingClientRect(), view = m.getCanvas().getBoundingClientRect();
          const nw = m.project([bounds.west, bounds.north]);
          const se = m.project([bounds.east, bounds.south]);
          frames.push([...values, rect.left - view.left - nw.x, rect.top - view.top - nw.y,
            rect.right - view.left - se.x, rect.bottom - view.top - se.y]);
        };
        return frames;
      }, newer.bounds);
      const last = '**/tropo/data/' + newer.steps[40].file;
      let requests = 0;
      await page.route(last, async route => { requests++; await delayed; await route.fallback(); });
      await Promise.all([page.waitForRequest(last), play.click()]);
      // Freeze while the next decode is pending, past one playback tick.
      // A software renderer can spend a whole interval on a single readback.
      // Advance the real shader clock to its midpoint independently of GPU speed.
      await page.clock.pauseAt(new Date(await page.evaluate(() => Date.now()) + 2_000));
      await expect(slider).toHaveValue('40');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      release();
      await expect(panel.locator('.tropo-motion')).toHaveCount(1);
      await page.clock.runFor(48);
      await expect(slider).toHaveValue('41');
      await expect(panel).toHaveAttribute('data-frame', 'moving');
      await page.clock.fastForward(467);
      await page.clock.resume();
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      const pixels = await samples.jsonValue();
      expect(pixels.some(([left, right, anchor, start, end]) =>
        left > 154 && right > 154 && anchor > 154 && start < 115 && end < 115), JSON.stringify(pixels)).toBe(true);
      expect(pixels.every(row => row[5] > 15 && row[5] < 85), JSON.stringify(pixels)).toBe(true);
      expect(pixels.every(row => row.slice(6).every(error => Math.abs(error) < 1))).toBe(true);
      await expect(panel.locator('.tropo-motion')).toHaveCount(0);
      expect(requests).toBe(1);
      expect(await camera()).toEqual(initial);
      expect(await map.evaluate(m => m.getPaintProperty('tropo', 'raster-opacity'))).toBeCloseTo(.78);
      expect(await map.evaluate(m => (m.getSource('tropo') as ImageSource).url)).toContain(newer.steps[40].file);
      await expect(play).toHaveText('Replay');
    } finally {
      release();
      await browser.close();
    }
  });

browserTest('motion preferences and manual seeks show only exact layers, failed preloads stop and retry',
  { timeout: 90_000 }, async () => {
    const browser = await chromium.launch(browserLaunchOptions());
    try {
      const page = await browser.newPage({ serviceWorkers: 'block', reducedMotion: 'reduce' });
      const { panel, slider, map, play } = await movingForecast(page, true);
      const last = '**/tropo/data/' + newer.steps[40].file;
      await page.route(last, route => route.fulfill({ status: 503 }), { times: 1 });
      await play.click();
      await expect(panel).toHaveAttribute('data-frame', 'failed');
      await expect(play).toHaveText('Replay');
      expect(await map.evaluate(m => m.getLayoutProperty('tropo', 'visibility'))).toBe('none');
      await page.getByRole('button', { name: 'Retry layer' }).click();
      await expect(panel).toHaveAttribute('data-frame', 'ready');

      // A speculative second frame must not hide a failed first frame.
      const first = '**/tropo/data/' + newer.steps[0].file;
      await page.route(first, route => route.fulfill({ status: 503 }), { times: 1 });
      const failed = page.waitForResponse(first);
      await play.click();
      expect((await failed).status()).toBe(503);
      await expect(panel).toHaveAttribute('data-frame', 'failed');
      await expect(play).toHaveText('Play');
      await expect(slider).toHaveValue('1');
      await page.getByRole('button', { name: 'Retry layer' }).click();
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      await expect(slider).toHaveValue('1');

      await slider.fill('40');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      const states = await panel.evaluateHandle(element => {
        const log: string[] = [];
        new MutationObserver(() => log.push(element.getAttribute('data-frame')!))
          .observe(element, { attributes: true, attributeFilter: ['data-frame'] });
        return log;
      });
      await play.click();
      await expect(slider).toHaveValue('41');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      await page.emulateMedia({ reducedMotion: 'no-preference' });
      await page.evaluate(() => {
        document.documentElement.setAttribute('data-motion-paused', '');
        window.dispatchEvent(new Event('ukmesh-motion'));
      });
      await slider.fill('40');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      await play.click();
      await expect(slider).toHaveValue('41');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      expect(await states.jsonValue()).not.toContain('moving');
      await page.evaluate(() => {
        document.documentElement.removeAttribute('data-motion-paused');
        window.dispatchEvent(new Event('ukmesh-motion'));
      });
      await slider.fill('40');
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      await play.click();
      await page.clock.pauseAt(new Date(await page.evaluate(() => Date.now()) + 1_000));
      await expect(panel.locator('.tropo-motion')).toHaveCount(1);
      await page.clock.runFor(48);
      await expect(panel).toHaveAttribute('data-frame', 'moving');
      await expect(play).toHaveText('Pause');
      await expect(page.getByText('Interpolated motion')).toBeVisible();
      await slider.fill('39');
      await page.clock.resume();
      await expect(panel).toHaveAttribute('data-frame', 'ready');
      await expect(slider).toHaveValue('39');
      expect(await map.evaluate(m => (m.getSource('tropo') as ImageSource).url)).toContain(newer.steps[38].file);
      expect(await map.evaluate(m => m.getPaintProperty('tropo', 'raster-opacity'))).toBeCloseTo(.85);
      await expect(panel.locator('.tropo-motion')).toHaveCount(0);
    } finally {
      await browser.close();
    }
  });

browserTest('the final time can be paused and a denied animation context falls back to exact playback',
  { timeout: 75_000 }, async () => {
    const browser = await chromium.launch(browserLaunchOptions());
    try {
      for (const blocked of [false, true]) {
        const page = await browser.newPage({ serviceWorkers: 'block', reducedMotion: 'no-preference' });
        if (blocked) await page.addInitScript(() => {
          const get = HTMLCanvasElement.prototype.getContext;
          Object.defineProperty(HTMLCanvasElement.prototype, 'getContext', {
            value(this: HTMLCanvasElement, name: string, ...args: unknown[]) {
              if (name === 'webgl2' && this.classList.contains('tropo-motion')) return null;
              return Reflect.apply(get, this, [name, ...args]);
            },
          });
        });
        const { panel, slider, map, play } = await movingForecast(page, true);
        if (!blocked) {
          await page.clock.pauseAt(new Date(await page.evaluate(() => Date.now()) + 1_000));
          await play.press('Enter');
          await expect(panel.locator('.tropo-motion')).toHaveCount(1);
          await expect(panel).toHaveAttribute('data-frame', 'ready');
          await expect(slider).toHaveValue('40');
          await play.press('Enter');
          await expect(panel.locator('.tropo-motion')).toHaveCount(0);
          await expect(slider).toHaveValue('40');
          expect(await map.evaluate(m => m.getPaintProperty('tropo', 'raster-opacity'))).toBeCloseTo(.85);
          await page.clock.resume();
        }
        await play.click();
        if (!blocked) {
          await page.clock.pauseAt(new Date(await page.evaluate(() => Date.now()) + 1_000));
          await expect(panel.locator('.tropo-motion')).toHaveCount(1);
          await page.clock.runFor(48);
        }
        await expect(slider).toHaveValue('41');
        if (!blocked) {
          await expect(panel).toHaveAttribute('data-frame', 'moving');
          await play.press('Enter');
          await page.clock.resume();
        }
        await expect(panel).toHaveAttribute('data-frame', 'ready');
        await expect(slider).toHaveValue('41');
        await expect(play).toHaveText('Replay');
        await expect(panel.locator('.tropo-motion')).toHaveCount(0);
        expect(await map.evaluate(m => (m.getSource('tropo') as ImageSource).url)).toContain(newer.steps[40].file);
        await page.close();
      }
    } finally {
      await browser.close();
    }
  });
