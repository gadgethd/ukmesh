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
  /** Precipitation in the hour that just ended (rain, snow and the rest), in mm. */
  precipitationNowMm: number | null;
  /** Sum over the next 24 complete hours; null when the window is incomplete. */
  precipitationNext24hMm: number | null;
  /** Maximum gust over the next 24 complete hours; null when incomplete. */
  maxGustNext24hKmh: number | null;
  todayHighC: number | null;
  todayLowC: number | null;
}

const CACHE_TTL_MS = 15 * 60_000;
// Send only the model lookup cell for the public site. At UK latitudes the
// rounding changes the point by at most about 670 m. Use it for the cache too.
const POSITION_DECIMALS = 2;
function weatherCell(latitude: number, longitude: number) {
  return { latitude: latitude.toFixed(POSITION_DECIMALS), longitude: longitude.toFixed(POSITION_DECIMALS) };
}

function weatherKey(latitude: number, longitude: number) {
  const cell = weatherCell(latitude, longitude);
  return cell.latitude + ',' + cell.longitude;
}
const FORECAST_HOURS = 24;
const TREND_HOURS = 3;

type CacheEntry = { expires: number; value: SiteConditions };

const cache = new Map<string, CacheEntry>();

const weatherTime = new Intl.DateTimeFormat('en-GB', {
  timeZone: 'UTC', month: 'short', day: 'numeric', year: 'numeric', hour: '2-digit', minute: '2-digit',
});
export function weatherSourceTime(observedAt: string | null): string {
  return observedAt ? weatherTime.format(new Date(observedAt)) + ' UTC' : 'Model time unavailable';
}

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
    ...weatherCell(latitude, longitude),
    current: [
      'temperature_2m', 'apparent_temperature', 'relative_humidity_2m',
      'wind_speed_10m', 'wind_gusts_10m', 'cloud_cover',
    ].join(','),
    hourly: ['precipitation', 'wind_gusts_10m', 'pressure_msl'].join(','),
    daily: ['temperature_2m_max', 'temperature_2m_min'].join(','),
    wind_speed_unit: 'kmh',
    forecast_days: '2',
    past_hours: String(TREND_HOURS),
    timezone: 'UTC',
  });
  return `https://api.open-meteo.com/v1/forecast?${params.toString()}`;
}

/** Parse an hourly timestamp, treating a missing zone suffix as UTC. */
function hourMs(value: unknown): number {
  if (typeof value !== 'string' || value.length === 0) return NaN;
  const hasZone = /(Z|[+-]\d{2}:?\d{2})$/.test(value);
  return Date.parse(hasZone ? value : `${value}Z`);
}

/**
 * Index of the hourly entry for the current model hour, or -1.
 * The hour is compared as a parsed UTC timestamp, so a malformed value such as
 * `23:99` cannot masquerade as the anchor. Deliberately no fallback: guessing
 * would attribute past data to "now".
 */
function anchorIndex(times: unknown[], observedAt: string | null): number {
  if (!observedAt) return -1;
  const anchor = Date.parse(`${observedAt.slice(0, 13)}:00:00Z`);
  if (!Number.isFinite(anchor)) return -1;
  return times.findIndex(value => hourMs(value) === anchor);
}

/** The 24 hourly values after the anchor, or null unless all are present and consecutive. */
function next24(values: unknown[], times: unknown[], start: number): number[] | null {
  if (start < 0) return null;
  const out: number[] = [];
  for (let index = start + 1; index <= start + FORECAST_HOURS; index += 1) {
    const value = asNumber(values[index]);
    const previous = hourMs(times[index - 1]);
    const current = hourMs(times[index]);
    // Negative totals and gusts are invalid, including numeric missing-data flags.
    if (value === null || value < 0 || !Number.isFinite(previous) || !Number.isFinite(current)) return null;
    if (current - previous !== 3_600_000) return null;
    out.push(value);
  }
  return out;
}

export function summarizeOpenMeteo(payload: unknown): SiteConditions {
  const root = (payload && typeof payload === 'object' ? payload : {}) as Record<string, unknown>;
  const current = (root.current && typeof root.current === 'object' ? root.current : {}) as Record<string, unknown>;
  const hourly = (root.hourly && typeof root.hourly === 'object' ? root.hourly : {}) as Record<string, unknown>;
  const daily = (root.daily && typeof root.daily === 'object' ? root.daily : {}) as Record<string, unknown>;

  const observedAt = parseOpenMeteoTime(current.time);
  const times = arrayAt(hourly.time);
  const start = anchorIndex(times, observedAt);

  const pressure = arrayAt(hourly.pressure_msl);
  const pressureNow = start >= 0 ? asNumber(pressure[start]) : null;
  const pressureTrend = start >= TREND_HOURS
    && hourMs(times[start]) - hourMs(times[start - TREND_HOURS]) === TREND_HOURS * 3_600_000
    ? (() => {
      const then = asNumber(pressure[start - TREND_HOURS]);
      return pressureNow !== null && then !== null ? Math.round((pressureNow - then) * 10) / 10 : null;
    })() : null;

  const gusts = next24(arrayAt(hourly.wind_gusts_10m), times, start);
  const precipitation = next24(arrayAt(hourly.precipitation), times, start);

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
    // Open-Meteo hourly values cover the preceding hour: the anchor row is the
    // hour that just ended, not the clock hour in progress.
    precipitationNowMm: start >= 0 ? asNumber(arrayAt(hourly.precipitation)[start]) : null,
    precipitationNext24hMm: precipitation === null ? null
      : Math.round(precipitation.reduce((sum, value) => sum + value, 0) * 10) / 10,
    maxGustNext24hKmh: gusts === null ? null : Math.max(...gusts),
    todayHighC: arrayAt(daily.temperature_2m_max).map(asNumber)[0] ?? null,
    todayLowC: arrayAt(daily.temperature_2m_min).map(asNumber)[0] ?? null,
  };
}

export interface LoadOptions {
  fetchImpl?: typeof fetch;
  signal?: AbortSignal;
  now?: number;
}

export function cachedConditions(latitude: number, longitude: number) {
  const entry = cache.get(weatherKey(latitude, longitude));
  return entry && entry.expires > Date.now() ? entry.value : undefined;
}

/** Fetch (or reuse) conditions for a position. Throws when Open-Meteo fails. */
export async function loadSiteConditions(
  latitude: number,
  longitude: number,
  { fetchImpl = fetch, now = Date.now(), signal }: LoadOptions = {},
): Promise<SiteConditions> {
  const key = weatherKey(latitude, longitude);
  const hit = cache.get(key);
  if (hit && hit.expires > now) return hit.value;
  const url = openMeteoUrl(latitude, longitude);
  const read = async (attempt: AbortSignal) => {
    const response = await fetchImpl(url, {
      headers: { accept: 'application/json' }, credentials: 'omit', referrerPolicy: 'no-referrer', signal: attempt,
    });
    if (!response.ok) throw new Error(`Open-Meteo returned ${response.status}`);
    const payload = await response.json();
    attempt.throwIfAborted();
    return summarizeOpenMeteo(payload);
  };

  // Reserve the last five seconds of the existing budget for one stalled lookup.
  const deadline = AbortSignal.timeout(11_000);
  const budget = signal ? AbortSignal.any([signal, deadline]) : deadline;
  const firstTimeout = AbortSignal.timeout(6_000);
  let value: SiteConditions;
  try {
    value = await read(AbortSignal.any([budget, firstTimeout]));
  } catch (error) {
    // Reading a timed-out response body can throw AbortError instead of TimeoutError.
    if (!firstTimeout.aborted || budget.aborted || typeof document === 'undefined'
      || document.visibilityState !== 'visible' || !(error instanceof DOMException)
      || (error.name !== 'TimeoutError' && error.name !== 'AbortError')) throw error;
    value = await read(budget);
  }
  cache.set(key, { expires: now + CACHE_TTL_MS, value });
  return value;
}

export function clearSiteConditionsCache(): void {
  cache.clear();
}
