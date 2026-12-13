/**
 * Local conditions for a repeater site, from Open-Meteo (free, no key).
 *
 * Open-Meteo's hourly precipitation and gust values describe the preceding
 * hour, and its timestamps are UTC without a suffix. Both are handled here so
 * callers never have to think about them: the forecast window is the 24 hours
 * after the current hour, and only a complete window yields totals.
 *
 * The fetch is client-side and cached for 15 minutes per rounded position. A
 * failure is surfaced to the caller so the panel can offer a retry; it must
 * never take the rest of the repeater page down with it.
 */

export interface SiteConditions {
  /** UTC ISO timestamp of the model hour, or null when Open-Meteo omits it. */
  observedAt: string | null;
  temperatureC: number | null;
  feelsLikeC: number | null;
  humidityPct: number | null;
  /** Mean-sea-level pressure, the same variable used for the trend. */
  pressureHpa: number | null;
  /** Pressure now minus three hours ago, in hPa. Null when the history is short. */
  pressureTrendHpa: number | null;
  windKmh: number | null;
  gustKmh: number | null;
  cloudPct: number | null;
  /** Precipitation during the current hour (rain, snow and the rest), in mm. */
  precipitationNowMm: number | null;
  /** Sum over the next 24 complete hours; null when the window is incomplete. */
  precipitationNext24hMm: number | null;
  /** Maximum gust over the next 24 complete hours; null when incomplete. */
  maxGustNext24hKmh: number | null;
  todayHighC: number | null;
  todayLowC: number | null;
}

const CACHE_TTL_MS = 15 * 60_000;
const CACHE_POSITION_DECIMALS = 3;
const FORECAST_HOURS = 24;
const TREND_HOURS = 3;

type CacheEntry = { expires: number; value: SiteConditions };

const cache = new Map<string, CacheEntry>();

function asNumber(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function arrayAt(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

/** Open-Meteo returns UTC timestamps without a suffix; parse them as UTC. */
export function parseOpenMeteoTime(value: unknown): string | null {
  if (typeof value !== 'string' || value.length === 0) return null;
  const hasZone = /(Z|[+-]\d{2}:?\d{2})$/.test(value);
  const stamp = Date.parse(hasZone ? value : `${value}Z`);
  return Number.isFinite(stamp) ? new Date(stamp).toISOString() : null;
}

export function openMeteoUrl(latitude: number, longitude: number): string {
  const params = new URLSearchParams({
    latitude: latitude.toFixed(4),
    longitude: longitude.toFixed(4),
    current: [
      'temperature_2m', 'apparent_temperature', 'relative_humidity_2m',
      'wind_speed_10m', 'wind_gusts_10m', 'cloud_cover', 'precipitation',
    ].join(','),
    hourly: ['precipitation', 'wind_gusts_10m', 'pressure_msl'].join(','),
    daily: ['temperature_2m_max', 'temperature_2m_min'].join(','),
    forecast_days: '2',
    past_hours: String(TREND_HOURS),
    timezone: 'UTC',
  });
  return `https://api.open-meteo.com/v1/forecast?${params.toString()}`;
}

/** Index of the hourly entry for the current model hour. */
function anchorIndex(times: string[], observedAt: string | null): number {
  if (times.length === 0) return -1;
  if (observedAt) {
    const hour = observedAt.slice(0, 13); // YYYY-MM-DDTHH
    const exact = times.findIndex(value => value.startsWith(hour));
    if (exact >= 0) return exact;
  }
  return 0;
}

export function summarizeOpenMeteo(payload: unknown): SiteConditions {
  const root = (payload && typeof payload === 'object' ? payload : {}) as Record<string, unknown>;
  const current = (root.current && typeof root.current === 'object' ? root.current : {}) as Record<string, unknown>;
  const hourly = (root.hourly && typeof root.hourly === 'object' ? root.hourly : {}) as Record<string, unknown>;
  const daily = (root.daily && typeof root.daily === 'object' ? root.daily : {}) as Record<string, unknown>;

  const observedAt = parseOpenMeteoTime(current.time);
  const times = arrayAt(hourly.time).filter((value): value is string => typeof value === 'string');
  const start = anchorIndex(times, observedAt);

  const pressure = arrayAt(hourly.pressure_msl).map(asNumber);
  const pressureNow = start >= 0 ? pressure[start] ?? null : null;
  const pressureThen = start >= TREND_HOURS ? pressure[start - TREND_HOURS] : null;
  const pressureTrend = pressureNow !== null && pressureThen !== null
    ? Math.round((pressureNow - pressureThen) * 10) / 10 : null;

  const future = (values: unknown[]) => start < 0 ? [] : values.slice(start + 1, start + 1 + FORECAST_HOURS);
  const gusts = future(arrayAt(hourly.wind_gusts_10m)).map(asNumber).filter((value): value is number => value !== null);
  const precipitation = future(arrayAt(hourly.precipitation)).map(asNumber).filter((value): value is number => value !== null);
  const complete = gusts.length === FORECAST_HOURS && precipitation.length === FORECAST_HOURS;

  return {
    observedAt,
    temperatureC: asNumber(current.temperature_2m),
    feelsLikeC: asNumber(current.apparent_temperature),
    humidityPct: asNumber(current.relative_humidity_2m),
    pressureHpa: pressureNow,
    pressureTrendHpa: pressureTrend,
    windKmh: asNumber(current.wind_speed_10m),
    gustKmh: asNumber(current.wind_gusts_10m),
    cloudPct: asNumber(current.cloud_cover),
    precipitationNowMm: asNumber(current.precipitation),
    precipitationNext24hMm: complete
      ? Math.round(precipitation.reduce((sum, value) => sum + value, 0) * 10) / 10 : null,
    maxGustNext24hKmh: complete ? Math.max(...gusts) : null,
    todayHighC: arrayAt(daily.temperature_2m_max).map(asNumber)[0] ?? null,
    todayLowC: arrayAt(daily.temperature_2m_min).map(asNumber)[0] ?? null,
  };
}

export interface LoadOptions {
  fetchImpl?: typeof fetch;
  now?: number;
}

/** Fetch (or reuse) conditions for a position. Throws when Open-Meteo fails. */
export async function loadSiteConditions(
  latitude: number,
  longitude: number,
  { fetchImpl = fetch, now = Date.now() }: LoadOptions = {},
): Promise<SiteConditions> {
  const key = `${latitude.toFixed(CACHE_POSITION_DECIMALS)},${longitude.toFixed(CACHE_POSITION_DECIMALS)}`;
  const hit = cache.get(key);
  if (hit && hit.expires > now) return hit.value;
  const response = await fetchImpl(openMeteoUrl(latitude, longitude), { headers: { accept: 'application/json' } });
  if (!response.ok) throw new Error(`Open-Meteo returned ${response.status}`);
  const value = summarizeOpenMeteo(await response.json());
  cache.set(key, { expires: now + CACHE_TTL_MS, value });
  return value;
}

export function clearSiteConditionsCache(): void {
  cache.clear();
}
