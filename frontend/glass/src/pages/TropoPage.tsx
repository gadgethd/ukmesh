import { SitePageHeader } from './shared/SitePageHeader.js';
import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import bundled from './ukmesh/weather/index.json';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import {
  TROPO_TIERS,
  bestStep,
  formatGenerated,
  formatValid,
  formatValidShort,
  initialStepIndex,
  stalenessHours,
  tierFor,
  type TropoIndex,
} from './tropoModel.js';
import './tropo-page.css';
import './network-view.css';
import './forecast.css';

// Load the timeline and fetch the current forecast while MapLibre downloads.
const TropoMap = React.lazy(() => import('../components/Map/TropoMap.js')
  .then(module => ({ default: module.TropoMap })));

// The bundled fallback and the DEV service both use the worker's --glass
// rendering. A newer forecast uses the immutable paths from its manifest.
const frameUrls = import.meta.glob<string>('./ukmesh/weather/*.png', { eager:true, query:'?url', import:'default' });
function frameFile(data:TropoIndex, index:number) {
  const file = data.steps[index].file;
  return (data.run === bundled.run && frameUrls['./ukmesh/weather/'+file.split('/').pop()]) || '/tropo/data/'+file;
}
const FORECAST_URL = '/tropo/data/index.json';
const PLAY_INTERVAL_MS = Math.round(1400 / 1.5);

export const TropoPage: React.FC = () => {
  const [data, setData] = useState<TropoIndex>(bundled);
  const [selected, setSelected] = useState(() => initialStepIndex(bundled));
  const [opacity,setOpacity]=useState(85);
  const [playing, setPlaying] = useState(false);
  const legend = useRef<HTMLDetailsElement>(null);

  useLayoutEffect(() => {
    const compact = window.matchMedia('(max-width: 900px), (max-height: 620px)');
    const update = () => { if (legend.current) legend.current.open = !compact.matches; };
    update();
    compact.addEventListener('change', update);
    return () => compact.removeEventListener('change', update);
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    fetch(FORECAST_URL, { signal: controller.signal, cache: 'no-store' })
      .then(async (response) => {
        if (!response.ok) throw new Error(`Forecast data is unavailable (HTTP ${response.status}).`);
        return (await response.json()) as TropoIndex;
      })
      .then((payload) => {
        if (controller.signal.aborted) return;
        if (!Array.isArray(payload.steps) || payload.steps.length === 0) {
          throw new Error('The forecast manifest contains no steps.');
        }
        if (payload.run <= bundled.run) return;
        setData(payload);
        setSelected(initialStepIndex(payload));
      })
      .catch(() => { /* Keep the dated model and staleness indicator. */ });
    return () => controller.abort();
  }, []);

  useEffect(() => {
    if (!playing || !data) return undefined;
    const timer = window.setInterval(() => {
      setSelected((current) => (current + 1) % data.steps.length);
    }, PLAY_INTERVAL_MS);
    return () => window.clearInterval(timer);
  }, [playing, data]);

  const step = data?.steps[selected] ?? null;
  const best = useMemo(() => bestStep(data), [data]);
  const stale = data ? stalenessHours(data.generated_at) > 12 : false;
  const tier = step ? tierFor(step.max_index) : TROPO_TIERS[0];
  const setStep = (next: number) => {
    if (!data) return;
    setPlaying(false);
    setSelected(Math.max(0, Math.min(data.steps.length - 1, next)));
  };

  if(!step)return null;
  const peak=Math.round(step.max_index);
  const date=(iso:string)=>new Date(iso).toLocaleDateString('en-GB',{weekday:'short',day:'numeric',timeZone:'UTC'});
  return <div className="forecast-view">
    <SitePageHeader title="Tropospheric ducting" subtitle="Analysis"/>
    <div className="forecast-scene">
      <LazyMapBoundary className="tropo-map" label="Forecast map">
        <TropoMap bounds={data.bounds} imageUrl={frameFile(data,selected)} opacity={opacity/100}/>
      </LazyMapBoundary>
      <aside className="forecast-key">
        <div className="forecast-index">
          <div><h2>UK peak index</h2><strong>{peak}<small> / 150</small></strong></div>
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
        <strong>{formatValid(step.valid)}</strong>
        <div className="forecast-buttons">
          <button type="button" disabled={!selected} aria-label="Previous forecast step" onClick={()=>setStep(selected-1)}>‹</button>
          <button className="tropo-page__play" type="button" title="Play at 1.5× speed" onClick={()=>setPlaying(!playing)}>
            <svg width="14" height="14" viewBox="0 0 14 14" fill="currentColor" aria-hidden="true"><path d={playing?'M2 1h4v12H2zm7 0h4v12H9z':'M2 1v12l11-6z'}/></svg>{playing?'Pause':'Play'}</button>
          <button type="button" disabled={selected===data.steps.length-1} aria-label="Next forecast step" onClick={()=>setStep(selected+1)}>›</button>
        </div>
      </div>
      <div className="forecast-plot">
        {data.steps.map((s,i)=><button key={s.valid} type="button" aria-pressed={i===selected}
          onClick={()=>setStep(i)} title={formatValid(s.valid)+' · Peak '+Math.round(s.max_index)}
          aria-label={formatValid(s.valid)+' · Peak '+Math.round(s.max_index)}>
          <i style={{height:Math.max(4,100*s.max_index/Math.max(1,best?.max_index??1))+'%',backgroundColor:s.max_index<40?'var(--accent)':tierFor(s.max_index).color}}/>
          {(i===0||s.valid.slice(11,13)==="00")&&i<data.steps.length-2&&<span>{date(s.valid)}</span>}
        </button>)}
      </div>
      {best&&<button className="forecast-best" type="button" onClick={()=>setStep(best.index)}>
        <span>Strongest window ↗</span><strong>{formatValidShort(best.valid)} UTC</strong>
      </button>}
    </div>
    <footer><span>{data.model} · {data.cycle}</span><span>Updated {formatGenerated(data.generated_at)}</span>
      {stale&&<b>Stale forecast</b>}</footer>
  </div>;
};
