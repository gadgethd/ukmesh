import { SitePageHeader } from './shared/SitePageHeader.js';
import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import bundled from './ukmesh/weather/index.json';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import type { PrepareFrame } from '../components/Map/forecastRaster.js';
import { TROPO_TIERS, formatGenerated, formatValid, tierFor, type TropoIndex, type TropoStep } from './tropoModel.js';
import {
  type LandForecast, PLAY_INTERVAL_MS, advanceFrame, comparePublication, forecastSummary, replaceRun, selectFrame, startTimeline, togglePlayback, validRun,
} from './forecastTimeline.js';
import './tropo-page.css';
import './network-view.css';
import './forecast.css';

// Load the timeline and fetch the current forecast while MapLibre downloads.
function loadMap() {
  return React.lazy(() => import('../components/Map/TropoMap.js')
    .then(module => ({ default: module.TropoMap }))
    .catch(() => ({ default: ({ retry }: { retry: () => void }) =>
      <div className="forecast-map-state" data-basemap="unavailable" role="alert">Map unavailable.
        <button type="button" onClick={retry}>Retry map</button>
      </div> })));
}

// The bundled fallback and the DEV service both use the worker's --glass
// rendering. A newer forecast uses the immutable paths from its manifest.
const frameUrls = import.meta.glob<string>('./ukmesh/weather/*.png', { eager:true, query:'?url', import:'default' });
function frameFile(data:TropoIndex, index:number) {
  const file = data.steps[index].file;
  return (data === bundled && frameUrls['./ukmesh/weather/'+file.split('/').pop()]) || '/tropo/data/'+file;
}
const FORECAST_URL = '/tropo/data/index.json';
const day = new Intl.DateTimeFormat('en-GB', { timeZone: 'UTC', weekday: 'short', day: 'numeric' });
const time = new Intl.DateTimeFormat('en-GB', { timeZone: 'UTC', hour: '2-digit', minute: '2-digit' });

function axisLabel(step: TropoStep) {
  const date = new Date(step.valid);
  return day.format(date) + ' · ' + time.format(date);
}

export const TropoPage: React.FC = () => {
  const [now, setNow] = useState(Date.now);
  const [timeline, update] = useState(() => startTimeline(bundled, now));
  const [announcedStep, setAnnouncedStep] = useState<TropoStep>();
  const { data, step, playing, notice } = timeline;
  const [opacity, setOpacity] = useState(85);
  const [moving, setMoving] = useState(false);
  const [mapAttempt, setMapAttempt] = useState(0);
  const TropoMap = useMemo(loadMap, [mapAttempt]);
  const [refresh, setRefresh] = useState<'checking' | 'ready' | 'empty' | 'failed'>('checking');
  const legend = useRef<HTMLDetailsElement>(null);
  const prepare = useRef<PrepareFrame | null>(null);

  useLayoutEffect(() => {
    const compact = window.matchMedia('(max-width: 900px), (max-height: 620px)');
    const update = () => { if (legend.current) legend.current.open = !compact.matches; };
    update();
    compact.addEventListener('change', update);
    return () => compact.removeEventListener('change', update);
  }, []);

  useEffect(() => {
    if (refresh !== 'checking') return;
    const controller = new AbortController();
    const timeout = window.setTimeout(() => {
      controller.abort();
      setRefresh('failed');
    }, 15_000);
    fetch(FORECAST_URL, { signal: controller.signal, cache: 'no-store' })
      .then(async (response) => {
        if (!response.ok) throw new Error(`Forecast data is unavailable (HTTP ${response.status}).`);
        return response.status === 204 ? null : (await response.json()) as LandForecast;
      })
      .then((payload) => {
        if (controller.signal.aborted) return;
        if (!payload || (Array.isArray(payload.steps) && !payload.steps.length)) {
          setRefresh('empty');
          return;
        }
        if (!validRun(payload) || comparePublication(payload, data) < 0) {
          setRefresh('failed');
          return;
        }
        const received = Date.now();
        setNow(received);
        update(current => replaceRun(current, payload, received));
        setRefresh('ready');
      })
      .catch(() => { if (!controller.signal.aborted) setRefresh('failed'); })
      .finally(() => window.clearTimeout(timeout));
    return () => { window.clearTimeout(timeout); controller.abort(); };
  }, [refresh, data]);

  useEffect(() => {
    if (!playing) return;
    // Fetch at most one step ahead. Keep the current time and layer paired
    // if the connection takes longer than a tick. The timeline works alone
    // while MapLibre loads and on devices without WebGL.
    const controller = new AbortController();
    const next = data.steps.indexOf(step) + 1;
    const prepared = prepare.current?.(frameFile(data, next), controller.signal);
    const timer = window.setTimeout(async () => {
      const failure = await prepared;
      if (controller.signal.aborted) return;
      update(current => {
        if (current.step !== step || !current.playing) return current;
        // Keep the failed time selected so Retry loads the missing image.
        if (failure === 'current-failed') return { ...current, playing: false, playingFrom: undefined };
        const advanced = advanceFrame(current);
        return failure === 'next-failed' ? { ...advanced, playing: false } : advanced;
      });
    }, PLAY_INTERVAL_MS);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [playing, data, step]);

  // Refresh exactly when a frame passes or the 12-hour freshness window ends.
  // Also re-check the clock when a background tab becomes visible again.
  useEffect(() => {
    const change = () => setNow(Date.now());
    const valid = data.steps.find(frame => Date.parse(frame.valid) >= now);
    const staleAt = Date.parse(data.generated_at) + 12 * 3_600_000;
    const at = Math.min(valid ? Date.parse(valid.valid) : Infinity, staleAt >= now ? staleAt : Infinity);
    const timer = Number.isFinite(at)
      ? window.setTimeout(change, Math.min(2_147_483_647, Math.max(1, at - Date.now() + 1))) : undefined;
    document.addEventListener('visibilitychange', change);
    return () => {
      window.clearTimeout(timer);
      document.removeEventListener('visibilitychange', change);
    };
  }, [data, now]);

  const { runPeak, nextPeak, ceiling, expired, stale } = useMemo(() => forecastSummary(data, now), [data, now]);
  const frames = data.steps;
  const last = frames.length - 1;
  const selected = frames.indexOf(step);
  const tier = tierFor(step.max_index);
  const peak = step.max_index.toFixed(1);
  // The clock stops advancing as soon as the final time is selected.
  // Keep Pause available until its last intermediate image has settled.
  const canPause = playing || moving;
  const playLabel = canPause ? 'Pause' : selected === last || expired ? 'Replay' : 'Play';
  const choose = (frame: TropoStep, announce = false) => {
    setAnnouncedStep(announce ? frame : undefined);
    update(current => selectFrame(current, frame));
  };
  const jump = (frame: TropoStep, label: string) => (
    <button type="button" onClick={() => choose(frame, true)} className="forecast-best">
      <span>{label}<strong>{frame.max_index.toFixed(1)}</strong></span>
      <time dateTime={frame.valid}>{formatValid(frame.valid)}</time>
    </button>
  );
  const status = expired ? 'Forecast expired' : stale ? 'Stale forecast' : '';
  const valueText = formatValid(step.valid) + ', UK land peak ' + peak + ', ' + tier.shortLabel
    + ', frame ' + (selected + 1) + ' of ' + frames.length;
  return <div className="forecast-view" data-expired={expired} data-refresh={refresh} data-moving={moving}>
    <SitePageHeader title="Tropospheric ducting" subtitle={expired ? 'Past forecast only' : 'Analysis'}/>
    <div className="forecast-scene">
      <LazyMapBoundary className="tropo-map" label="Forecast map"
        fallback={<div className="forecast-map-state" role="status">Loading forecast map…</div>}>
        <TropoMap key={mapAttempt} bounds={data.bounds} imageUrl={frameFile(data,selected)} opacity={opacity/100}
          prepare={prepare} onMoving={setMoving} fromUrl={timeline.playingFrom && frameFile(data, selected - 1)}
          retry={() => setMapAttempt(n => n + 1)}/>
      </LazyMapBoundary>
      <aside className="forecast-key">
        <div className="forecast-index" id="forecast-peak">
          <div><h2>UK land peak</h2><strong>{peak}<small> / 150</small></strong></div>
          <span style={{color:tier.min?tier.color:'var(--accent)'}}>{tier.shortLabel}</span>
        </div>
        <details ref={legend}>
          <summary>Ducting potential</summary>
          <div className="forecast-bands">
            {TROPO_TIERS.map(t=><div key={t.min} className={tier===t?'active':''}>
              <i style={{background:t.min?t.color:'linear-gradient(90deg,#173c78,#118ddc,#56e5dc)'}}/>{t.shortLabel}
              <span>{t.min}–{t.max}</span></div>)}
          </div>
          <label>Overlay <output>{opacity}%</output>
            <input type="range" aria-label="Overlay opacity" value={opacity} onChange={e=>setOpacity(+e.target.value)}/>
          </label>
        </details>
      </aside>
    </div>
    <div className="forecast-deck">
      <div className="forecast-readout">
        <div className="forecast-time" id="forecast-when">
          <strong><time dateTime={step.valid}>{formatValid(step.valid)}</time></strong>
          {status && <span role="status">{status}</span>}
        </div>
        <div className="forecast-buttons">
          <button type="button" aria-disabled={!selected} aria-label="Previous forecast step"
            onClick={() => { if (selected > 0) choose(frames[selected-1], true); }}>‹</button>
          <button className="tropo-page__play" type="button" disabled={!last}
            title={canPause ? 'Pause to see the exact forecast frame' : playLabel + ' at 1.5× speed'}
            onClick={() => {
              const clicked = Date.now();
              setAnnouncedStep(undefined);
              update(current => canPause && !current.playing
                ? selectFrame(current, current.step) : togglePlayback(current, clicked));
            }}>
            <svg width="14" height="14" viewBox="0 0 14 14" fill="currentColor" aria-hidden="true">
              <path d={canPause?'M2 1h4v12H2zm7 0h4v12H9z':'M2 1v12l11-6z'}/>
            </svg>{playLabel}
          </button>
          <button type="button" aria-disabled={selected===last} aria-label="Next forecast step"
            onClick={() => { if (selected < last) choose(frames[selected+1], true); }}>›</button>
        </div>
      </div>
      <div className="forecast-plot" style={{ '--frames': frames.length } as React.CSSProperties}>
        <div className="forecast-bars" aria-hidden="true">
          {[0, 40, ...(ceiling > 40 ? [ceiling] : [])].map(mark =>
            <span key={mark} className="forecast-tick" style={{ bottom: (100 * mark / ceiling) + '%' }}>
              <b>{mark}</b>
            </span>)}
          {frames.map(frame => (
            <div key={frame.valid} className="forecast-bar" data-selected={frame===step} data-past={Date.parse(frame.valid)<now}>
              <i style={{
                height: (100 * frame.max_index / ceiling) + '%',
                backgroundColor: frame.max_index < 40 ? 'var(--accent)' : tierFor(frame.max_index).color,
              }}/>
            </div>
          ))}
        </div>
        {/* Chromium can expose only the native frame number as valuetext. Link the visible readings as well. */}
        <input type="range" aria-label="Forecast time" aria-valuetext={valueText} aria-describedby="forecast-when forecast-peak"
          min={1} max={frames.length} step={1} value={selected + 1} onChange={event => choose(frames[event.currentTarget.valueAsNumber - 1])}/>
        <div className="forecast-dates" aria-hidden="true">
          <span>{axisLabel(frames[0])}</span>
          {last > 1 && <span>{axisLabel(frames[Math.floor(last / 2)])}</span>}
          {last > 0 && <span>{axisLabel(frames[last])}</span>}
        </div>
      </div>
      <div className="forecast-peaks" role="group" aria-label="UK land peaks">
        {nextPeak && jump(nextPeak, nextPeak === runPeak ? 'Next peak · run peak' : 'Next peak')}
        {runPeak !== nextPeak && jump(runPeak, Date.parse(runPeak.valid) < now ? 'Run peak · past' : 'Run peak')}
      </div>
    </div>
    <footer>
      <span>{data.model} · {data.cycle}</span>
      <span>Frame {selected + 1} of {frames.length} · +{step.forecast_hour}h</span>
      <span className="forecast-stamp">
        <span>Updated {formatGenerated(data.generated_at)}</span>
        {moving && <span>Interpolated motion</span>}
      </span>
      <span className="forecast-update" aria-live="polite">
        {refresh === 'checking' ? 'Checking for updates…'
          : refresh === 'empty' ? 'No new frames. Showing saved forecast.'
          : refresh === 'failed' ? 'Update failed. Showing saved forecast.' : ''}
        {refresh !== 'checking' && (refresh !== 'ready' || status) &&
          <button type="button" onClick={() => setRefresh('checking')}>
            {refresh === 'ready' ? 'Check for updates' : 'Retry update'}
          </button>}
      </span>
      <span className="ui-visually-hidden" role="status">{notice || (announcedStep === step ? valueText : '')}</span>
    </footer>
  </div>;
};
