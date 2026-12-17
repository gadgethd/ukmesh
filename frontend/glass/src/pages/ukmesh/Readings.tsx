import { windMph } from '../../utils/ukUnits.js';
import type { SiteConditions } from './siteConditions';
import './readings.css';

const symbols = {
  wind: 'M2 8h10a3 3 0 1 0-3-3M2 12h17a3 3 0 1 0-3-3M5 16h9a3 3 0 1 1-3 3',
  temperature: 'M9 14V5a3 3 0 1 1 6 0v9a5 5 0 1 1-6 0ZM12 9v9m5-12h2m-2 4h2',
  humidity: 'M12 2C9 7 5 11 5 15a7 7 0 0 0 14 0c0-4-4-8-7-13ZM8 15q0 3 3 4',
  pressure: 'M5 19a10 10 0 1 1 14 0M12 14l5-6M5 12h1m1-5 1 1m4-3v1m6 6h1',
};

function Icon({ name }: { name: keyof typeof symbols }) {
  return (
    <svg aria-hidden="true" className="conditions-icon" viewBox="0 0 24 24" fill="none"
      stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round">
      <path d={symbols[name]} />
    </svg>
  );
}

// Decorative streamlines, not a plot of measurements over time.
function WindRibbon() {
  return (
    <svg className="conditions-ribbon" aria-hidden="true" viewBox="0 0 320 90" preserveAspectRatio="none"
      fill="none" stroke="currentColor">
      {Array.from({ length: 12 }, (_, i) => (
        <path key={i} opacity={0.27 + (i % 4) * 0.15} strokeWidth={i % 3 === 0 ? 1.5 : 1}
          strokeDasharray={i % 2 ? '48 3 4 5' : '13 2 3 2'}
          d={`M-5 ${40 + i * 2} C115 ${132 - i * 4} 154 ${-17 + i * 4} 325 ${12 + i * 2}`} />
      ))}
    </svg>
  );
}

function Reading({ value, unit, digits = 0 }: { value: number | null | undefined; unit: string; digits?: number }) {
  if (value === undefined) return <strong>—</strong>;
  if (value === null) return <strong>N/A</strong>;
  return (
    <strong>
      {value.toLocaleString('en-GB', { minimumFractionDigits: digits, maximumFractionDigits: digits })}
      <span className="conditions-unit">{unit}</span>
    </strong>
  );
}

function PressureTrend({ trend }: { trend: number }) {
  if (Math.abs(trend) < 0.3) return <span>Steady</span>;
  return (
    <span>
      <span aria-hidden="true">{trend > 0 ? '↑' : '↓'} </span>
      {trend > 0 ? 'Up' : 'Down'} {Math.abs(trend).toFixed(1)} hPa in 3h
    </span>
  );
}

export function SiteConditionsReadings({ conditions: c }: { conditions: SiteConditions | undefined }) {
  const windy = c?.windKmh != null && c.windKmh > 0;
  // Match the old pace at 13 km/h and limit motion in high winds.
  const seconds = 48 / (7 + Math.min(50, Math.max(0, c?.windKmh ?? 0)));
  return (
    <div className="repeater-conditions">
      <dl className="conditions-readings">
        <div className="conditions-wind" data-flow={windy} style={{ "--wind-period": seconds + "s" } as React.CSSProperties}>
          <dt><Icon name="wind" />Wind</dt>
          <dd>
            <Reading value={windMph(c?.windKmh)} unit=" mph" />
            {windy && <WindRibbon />}
            <span>Gusts {!c ? '—' : c.gustKmh === null ? 'N/A' : `${windMph(c.gustKmh)} mph`}</span>
          </dd>
        </div>
        <div className="conditions-row">
          <dt><Icon name="temperature" />Temperature</dt>
          <dd>
            <Reading value={c?.temperatureC} unit="°C" digits={1} />
            {c?.feelsLikeC != null && <span>Feels like {c.feelsLikeC.toFixed(1)}°C</span>}
          </dd>
        </div>
        <div className="conditions-row">
          <dt><Icon name="humidity" />Humidity</dt>
          <dd><Reading value={c?.humidityPct} unit="%" /></dd>
        </div>
        <div className="conditions-row">
          <dt><Icon name="pressure" />Pressure (MSL)</dt>
          <dd>
            <Reading value={c?.pressureHpa} unit=" hPa" />
            {c?.pressureHpa != null && c.pressureTrendHpa !== null && <PressureTrend trend={c.pressureTrendHpa} />}
          </dd>
        </div>
      </dl>
    </div>
  );
}
