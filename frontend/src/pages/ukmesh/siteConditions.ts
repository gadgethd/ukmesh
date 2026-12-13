/**
 * Local conditions for a repeater site, from Open-Meteo (free, no key).
 *
 * The fetch is client-side and cached for 15 minutes per rounded position. A
 * failure is surfaced to the caller so the panel can offer a retry; it must
 * never take the rest of the repeater page down with it.
 */

export interface SiteConditions {
  observedAt: string;
  temperatureC: number | null;
  feelsLikeC: number | null;
  humidityPct: number | null;
  pressureHpa: number | null;
  /** Pressure now minus three hours ago, in hPa. Null when the history is short. */
  pressureTrendHpa: number | null;
  windKmh: number | null;
  gustKmh: number | null;
  cloudPct: number | null;
  rainNowMm: number | null;
  rainNext24hMm: number | null;
  maxGustNext24hKmh: number | null;
  todayHighC: number | null;
  todayLowC: number | null;
}

const CACHE_TTL_MS = 15 * 60_000;
const CACHE_POSITION_DECIMALS = 3;

type CacheEntry = { expires: number; value: SiteConditions };

const cache = new Map<string, CacheEntry>();

function asNumber(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function arrayAt(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

export function openMeteoUrl(latitude: number, longitude: number): string {
  const params = new URLSearchParams({
    latitude: latitude.toFixed(4),
    longitude: longitude.toFixed(4),
    current: [
      'temperature_2m', 'apparent_temperature', 'relative_humidity_2m', 'surface_pressure',
      'wind_speed_10m', 'wind_gusts_10m', 'cloud_cover', 'precipitation',
    ].join(','),
    hourly: ['precipitation', 'wind_gusts_10m', 'pressure_msl'].join(','),
    daily: ['temperature_2m_max', 'temperature_2m_min'].join(','),
    forecast_days: '2',
    timezone: 'UTC',
  });
  return `https://api.open-meteo.com/v1/forecast?${params.toString()}`;
}

/** Index of the first hourly entry at or after the observation time. */
function firstHourIndex(times: unknown[], observedAt: string): number {
  const observed = Date.parse(observedAt);
  if (!Number.isFinite(observed)) return 0;
  const index = times.findIndex(value => {
    const stamp = typeof value === 'string' ? Date.parse(value) : NaN;
    return Number.isFinite(stamp) && stamp >= observed - 30 * 60_000;
  });
  return index < 0 ? 0 : index;
}

export function summarizeOpenMeteo(payload: unknown): SiteConditions {
  const root = (payload && typeof payload === 'object' ? payload : {}) as Record<string, unknown>;
  const current = (root.current && typeof root.current === 'object' ? root.current : {}) as Record<string, unknown>;
  const hourly = (root.hourly && typeof root.hourly === 'object' ? root.hourly : {}) as Record<string, unknown>;
  const daily = (root.daily && typeof root.daily === 'object' ? root.daily : {}) as Record<string, unknown>;

  const observedAt = typeof current.time === 'string' ? current.time : new Date().toISOString();
  const hourTimes = arrayAt(hourly.time);
  const start = firstHourIndex(hourTimes, observedAt);
  const window = (values: unknown[]) => values.slice(start, start + 24);

  const gusts = window(arrayAt(hourly.wind_gusts_10m)).map(asNumber).filter((value): value is number => value !== null);
  const rain = window(arrayAt(hourly.precipitation)).map(asNumber).filter((value): value is number => value !== null);
  const pressure = arrayAt(hourly.pressure_msl).map(asNumber);

  const pressureNow = asNumber(current.surface_pressure) ?? pressure[start] ?? null;
  const pressureThreeHoursAgo = start >= 3 ? pressure[start - 3] : null;
  const pressureTrend = pressureNow !== null && pressureThreeHoursAgo != null
    ? Math.round((pressureNow - pressureThreeHoursAgo) * 10) / 10 : null;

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
    rainNowMm: asNumber(current.precipitation),
    rainNext24hMm: rain.length ? Math.round(rain.reduce((sum, value) => sum + value, 0) * 10) / 10 : null,
    maxGustNext24hKmh: gusts.length ? Math.max(...gusts) : null,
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
