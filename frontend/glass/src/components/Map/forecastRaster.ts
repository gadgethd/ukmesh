import type { ImageSource, Map } from 'maplibre-gl';
import type { TropoBounds } from '../../pages/tropoModel.js';
import { PLAY_INTERVAL_MS } from '../../pages/forecastTimeline.js';
import { MAP_INITIAL_LOAD_TIMEOUT_MS } from './mapConfig.js';
import { sampleForecast } from './forecastFlow.js';
import { ForecastWarp } from './forecastWarp.js';

export type PrepareFrame = (url: string, signal: AbortSignal) => Promise<'current-failed' | 'next-failed' | void>;
export type Frame = { url: string; status: 'ready' | 'moving' | 'failed' };
type Slide = { url: string; image: HTMLImageElement | null; flow?: Uint8Array; from?: HTMLImageElement };

function corners(b: TropoBounds): [[number, number], [number, number], [number, number], [number, number]] {
  return [[b.west, b.north], [b.east, b.north], [b.east, b.south], [b.west, b.south]];
}

// Give each decode its own identity. A superseded request can finish decoding
// after a seek, even if its network request has already been cancelled.
async function loadSlide(url: string, signal: AbortSignal): Promise<Slide> {
  const image = new Image();
  const cancel = () => image.removeAttribute('src');
  const timeout = window.setTimeout(cancel, MAP_INITIAL_LOAD_TIMEOUT_MS);
  signal.addEventListener('abort', cancel, { once: true });
  try {
    image.src = url;
    await image.decode();
    return { url, image };
  } catch {
    return { url, image: null };
  } finally {
    window.clearTimeout(timeout);
    signal.removeEventListener('abort', cancel);
  }
}

/** Owns the map's weather layer for one basemap style. Only the two adjacent
 * weather images move. All controls, labels and map geometry stay independent.
 */
export class ForecastRaster {
  private readonly source: ImageSource;
  private readonly motion = window.matchMedia('(prefers-reduced-motion: reduce)');
  private readonly warp: ForecastWarp;
  private loading?: AbortController;
  private worker?: Worker;
  private samples = new WeakMap<HTMLImageElement, Uint8Array>();
  private timer?: number;
  private next?: Slide;
  private target?: { slide: Slide; bounds: TropoBounds };
  private pending = false;
  private imageReady = Promise.resolve(false);
  private settleImage?: (ready: boolean) => void;
  private disposed = false;

  constructor(private map: Map, private bounds: TropoBounds, private opacity: number,
    private report: (frame: Frame | null) => void) {
    this.warp = new ForecastWarp(map, reason => {
      // The animation clock can beat the next timeline tick. If its
      // successor is already prepared, leave the exact endpoint on the
      // canvas instead of redrawing the whole map twice between steps.
      if (reason === 'complete' && this.next?.flow
        && this.next.from === this.target?.slide.image && this.canMove()) return;
      this.finish();
    });
    this.warp.opacity = opacity;
    map.addSource('tropo', { type: 'image', coordinates: corners(bounds) });
    this.source = map.getSource('tropo') as ImageSource;
    map.addLayer({ id: 'tropo', type: 'raster', source: 'tropo', paint: {
      'raster-opacity': opacity, 'raster-opacity-transition': { duration: 0, delay: 0 },
      'raster-fade-duration': 0, 'raster-resampling': 'linear',
    } }, map.getLayer('coast') ? 'coast' : 'fallback-coast');
    this.motion.addEventListener('change', this.finish);
    window.addEventListener('ukmesh-motion', this.finish);
    document.addEventListener('visibilitychange', this.finish);
    map.on('render', this.rendered);
  }

  private canMove() {
    return !this.motion.matches && !document.hidden && !document.documentElement.hasAttribute('data-motion-paused');
  }

  // Keep the block search out of React and off the map's render thread. A
  // seek cancels the only outstanding job, so a late result can't be reused.
  private estimate(before: HTMLImageElement, after: HTMLImageElement, signal: AbortSignal) {
    const a = this.samples.get(before) ?? sampleForecast(before);
    const b = sampleForecast(after);
    this.samples.set(after, b);
    const worker = this.worker ??= new Worker(new URL('./forecastFlow.worker.ts', import.meta.url), { type: 'module' });
    return new Promise<Uint8Array | undefined>(resolve => {
      const finish = (flow?: Uint8Array) => {
        clearTimeout(timeout);
        signal.removeEventListener('abort', cancel);
        worker.onmessage = worker.onerror = worker.onmessageerror = null;
        resolve(flow);
      };
      const cancel = () => {
        worker.terminate();
        this.worker = undefined;
        finish();
      };
      const timeout = window.setTimeout(cancel, PLAY_INTERVAL_MS * 2);
      signal.addEventListener('abort', cancel, { once: true });
      worker.onerror = worker.onmessageerror = cancel;
      worker.onmessage = event => finish(event.data);
      worker.postMessage([a, b]);
    });
  }

  prepare: PrepareFrame = async (url, signal) => {
    this.next = undefined;
    // Replay and Play immediately after a seek can start two downloads in
    // the same turn. MapLibre still holds the old texture until it draws the
    // chosen starting frame. Fetch ahead, then measure motion from the
    // confirmed image once it is visible.
    const download = loadSlide(url, signal);
    // Consecutive warps already have a decoded endpoint, even if a slow
    // repaint of the previous step was superseded.
    const ready = !!this.target || await this.imageReady;
    if (signal.aborted || this.disposed) return;
    if (!ready) return 'current-failed';
    const slide = await download;
    if (signal.aborted || this.disposed) return;
    const before = this.target?.slide.image ?? this.source.image, after = slide.image;
    if (this.canMove() && after && before instanceof HTMLImageElement
      && before.naturalWidth === after.naturalWidth && before.naturalHeight === after.naturalHeight) {
      try {
        if (this.warp.prepare(after)) slide.flow = await this.estimate(before, after, signal);
        if (signal.aborted || this.disposed) return;
        slide.from = before;
        // Start the handover during the first tick, with the current time
        // and image unchanged. Otherwise a slow map repaint can swallow
        // the first transition entirely on a large display.
        if (slide.flow && !this.pending && !this.warp.active && !this.target && this.canMove()
          && this.source.image === before && this.source.texture
          && this.warp.start(before, after, slide.flow, this.bounds, 0)) {
          this.map.setPaintProperty('tropo', 'raster-opacity', 0);
          signal.addEventListener('abort', this.releasePreview, { once: true });
          // Present the unchanged image, let MapLibre settle its style,
          // then start the clock on a fresh frame. Never wait for tiles.
          for (let i = 0; i < 3 && this.warp.holding; i++) {
            await new Promise<void>(resolve => requestAnimationFrame(() => resolve()));
          }
          if (signal.aborted || this.disposed) return;
        }
      } catch {
        // A restricted canvas must never prevent exact-frame playback.
      }
    }
    this.next = slide;
    if (!after) return 'next-failed';
  };

  private beginImage(url: string) {
    this.imageReady = new Promise<boolean>(resolve => { this.settleImage = resolve; });
    this.timer = window.setTimeout(() => this.fail(url), MAP_INITIAL_LOAD_TIMEOUT_MS);
  }

  private endImage(ready: boolean) {
    window.clearTimeout(this.timer);
    this.pending = false;
    this.settleImage?.(ready);
    this.settleImage = undefined;
  }

  select(url: string, bounds: TropoBounds, fromUrl?: string) {
    this.loading?.abort();
    this.bounds = bounds;
    this.endImage(false);
    const slide = this.next;
    this.next = undefined;
    const previous = this.target?.slide ?? this.source;
    const holding = this.warp.holding;
    if (fromUrl && slide?.url === url && slide.image && slide.from && slide.flow
      && previous.url === fromUrl && previous.image === slide.from && this.source.texture && this.canMove()
      && this.warp.start(slide.from, slide.image, slide.flow, bounds, PLAY_INTERVAL_MS)) {
      // Keep the map static through consecutive steps. Updating its image
      // source here causes vector and label redraws on every transition.
      if (!this.target && !holding) this.map.setPaintProperty('tropo', 'raster-opacity', 0);
      this.target = { slide, bounds };
      this.report({ url, status: 'moving' });
      return;
    }
    this.target = undefined;
    this.warp.stop();
    this.beginImage(url);
    if (fromUrl && slide?.url === url) {
      this.draw(slide, bounds);
      return;
    }
    this.map.setLayoutProperty('tropo', 'visibility', 'none');
    this.report(null);
    const controller = this.loading = new AbortController();
    void loadSlide(url, controller.signal).then(result => {
      if (!controller.signal.aborted) this.draw(result, bounds);
    });
  }

  private draw({ url, image }: Slide, bounds: TropoBounds) {
    if (!image) return this.fail(url);
    // The decoded-image API doesn't set the source URL. Keep the identity
    // available to the same instrumented readiness checks as a URL load.
    this.source.url = url;
    this.source.updateImage({ image, coordinates: corners(bounds) });
    this.map.setLayoutProperty('tropo', 'visibility', 'visible');
    this.setOpacity(this.opacity);
    this.pending = true;
  }

  private rendered = () => {
    if (!this.pending) return;
    if (this.source.texture && this.source.loaded()) {
      this.warp.stop();
      this.endImage(true);
      this.report({ url: this.source.url, status: 'ready' });
    }
  };

  setOpacity(value: number) {
    this.opacity = this.warp.opacity = value;
    if (this.warp.holding) this.warp.stop();
    if (!this.target) this.map.setPaintProperty('tropo', 'raster-opacity', value);
  }

  private releasePreview = () => {
    if (this.warp.holding && !this.disposed) this.setOpacity(this.opacity);
  };

  finish = () => {
    this.releasePreview();
    if (this.disposed || !this.target) return;
    const { slide, bounds } = this.target;
    this.target = undefined;
    this.beginImage(slide.url);
    this.draw(slide, bounds);
  };

  fail(url: string) {
    this.loading?.abort();
    this.target = undefined;
    this.warp.stop();
    this.endImage(false);
    // A failed download must never leave the old image under a new UTC time.
    this.map.setLayoutProperty('tropo', 'visibility', 'none');
    this.report({ url, status: 'failed' });
  }

  dispose() {
    this.disposed = true;
    this.worker?.terminate();
    this.loading?.abort();
    this.endImage(false);
    this.warp.dispose();
    this.motion.removeEventListener('change', this.finish);
    window.removeEventListener('ukmesh-motion', this.finish);
    document.removeEventListener('visibilitychange', this.finish);
    this.map.off('render', this.rendered);
  }
}
