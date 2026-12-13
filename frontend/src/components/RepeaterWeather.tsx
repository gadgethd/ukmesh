import { useEffect, useState } from 'react';
import { Link } from 'react-router';
import { LoadingIndicator } from './LoadingIndicator.js';
import {
  loadRepeaterWeather,
  pressureTrendLabel,
  weatherLabel,
  windDirectionLabel,
  type RepeaterWeather as RepeaterWeatherData,
} from '../features/repeater/weather.js';

type WeatherState = { key: string; value: RepeaterWeatherData | null };

function formatTemperature(value: number | null): string {
  return value === null ? '—' : `${Math.round(value)}°C`;
}

function formatPercent(value: number | null): string {
  return value === null ? '—' : `${Math.round(value)}%`;
}

function formatMillimetres(value: number | null): string {
  return value === null ? '—' : `${value.toFixed(1)} mm`;
}

function formatSpeed(value: number | null): string {
  return value === null ? '—' : `${Math.round(value)} mph`;
}

function formatRange(high: number | null, low: number | null): string {
  if (high === null || low === null) return 'Today —';
  return `Today ${Math.round(high)}–${Math.round(low)}°C`;
}

function hasPublicPosition(latitude: number | undefined, longitude: number | undefined): boolean {
  return typeof latitude === 'number' && typeof longitude === 'number'
    && Number.isFinite(latitude) && Number.isFinite(longitude)
    && !(latitude === 0 && longitude === 0);
}

export function RepeaterWeather({ latitude, longitude, nodeId }: {
  latitude?: number;
  longitude?: number;
  nodeId: string;
}) {
  const [attempt, setAttempt] = useState(0);
  const [state, setState] = useState<WeatherState>();
  const key = `${nodeId}:${latitude ?? 'n'}:${longitude ?? 'n'}:${attempt}`;

  useEffect(() => {
    if (!hasPublicPosition(latitude, longitude)) return undefined;
    const controller = new AbortController();
    void loadRepeaterWeather(latitude as number, longitude as number, controller.signal)
      .then(value => { if (!controller.signal.aborted) setState({ key, value }); })
      .catch(() => { if (!controller.signal.aborted) setState({ key, value: null }); });
    return () => controller.abort();
  }, [key, latitude, longitude]);

  if (!hasPublicPosition(latitude, longitude)) {
    return <p className="repeater-weather__note">No public position is published for this repeater, so local conditions cannot be shown.</p>;
  }

  const current = state?.key === key ? state : undefined;
  if (!current) return <LoadingIndicator label="Loading local weather…" variant="inline" />;

  if (current.value === null) {
    return (
      <div role="status">
        <p className="repeater-weather__note">Local weather is unavailable right now.</p>
        <button type="button" className="site-btn site-btn--ghost" onClick={() => setAttempt(value => value + 1)}>
          Retry weather
        </button>
      </div>
    );
  }

  const weather = current.value;
  const direction = windDirectionLabel(weather.windDirectionDeg);
  const windLine = [
    direction ? `${direction} ${formatSpeed(weather.windMph)}` : formatSpeed(weather.windMph),
    weather.gustMph === null ? null : `gusting ${formatSpeed(weather.gustMph)}`,
  ].filter((part): part is string => Boolean(part)).join(', ');
  const fields = [
    { label: 'Humidity', value: formatPercent(weather.humidityPct), meta: null },
    {
      label: 'Pressure',
      value: weather.pressureHpa === null ? '—' : `${Math.round(weather.pressureHpa)} hPa`,
      meta: weather.pressureTrendHpa === null ? null : pressureTrendLabel(weather.pressureTrendHpa),
    },
    { label: 'Cloud cover', value: formatPercent(weather.cloudCoverPct), meta: null },
    { label: 'Rain now', value: formatMillimetres(weather.precipitationMm), meta: null },
    { label: 'Rain next 24h', value: formatMillimetres(weather.rainNext24hMm), meta: null },
    { label: 'Max gust next 24h', value: formatSpeed(weather.maxGustNext24hMph), meta: null },
  ];

  return (
    <>
      <div className="repeater-weather__head">
        <div className="repeater-weather__now">
          <span className="repeater-weather__temp">{formatTemperature(weather.temperatureC)}</span>
          <div className="repeater-weather__summary">
            <strong>{weatherLabel(weather.weatherCode)}</strong>
            <span>Feels like {formatTemperature(weather.apparentC)} · Wind {windLine}</span>
          </div>
        </div>
        <span className="repeater-weather__badge">{formatRange(weather.highC, weather.lowC)}</span>
      </div>
      <div className="repeater-details-card__grid">
        {fields.map(field => (
          <div className="repeater-details-card__field" key={field.label}>
            <span className="repeater-details-card__label">{field.label}</span>
            <span className="repeater-details-card__value">{field.value}</span>
            {field.meta && <span className="repeater-details-card__meta">{field.meta}</span>}
          </div>
        ))}
      </div>
      <p className="repeater-weather__note">
        Weather at the repeater's published position, for local context. It does not confirm a radio path.
      </p>
      <div className="repeater-weather__footer">
        <span>
          {weather.observedAt ? `Observed ${weather.observedAt.slice(11, 16)} · ` : ''}
          <a href="https://open-meteo.com/" target="_blank" rel="noopener noreferrer">Weather by Open-Meteo ↗</a>
        </span>
        <Link to="/tropo">5-day tropospheric ducting forecast →</Link>
      </div>
    </>
  );
}
