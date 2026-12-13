import { fetchJson } from '../../utils/api.js';

/** Local conditions at a repeater, reduced to the fields the repeater page shows. */
export type RepeaterWeather = {
  observedAt: string | null;
  temperatureC: number;
  apparentC: number | null;
  humidityPct: number | null;
  pressureHpa: number | null;
  pressureTrendHpa: number | null;
  windMph: number | null;
  gustMph: number | null;
  windDirectionDeg: number | null;
  cloudCoverPct: number | null;
  precipitationMm: number | null;
  weatherCode: number | null;
  highC: number | null;
  lowC: number | null;
  rainNext24hMm: number | null;
  maxGustNext24hMph: number | null;
};

type NullableNumber = number | null;

/** The subset of the Open-Meteo forecast response this page consumes. */
export type OpenMeteoResponse = {
  current?: {
    time?: string;
    temperature_2m?: NullableNumber;
    apparent_temperature?: NullableNumber;
    relative_humidity_2m?: NullableNumber;
    pressure_msl?: NullableNumber;
    precipitation?: NullableNumber;
    weather_code?: NullableNumber;
    cloud_cover?: NullableNumber;
    wind_speed_10m?: NullableNumber;
    wind_gusts_10m?: NullableNumber;
    wind_direction_10m?: NullableNumber;
  } | null;
  hourly?: {
    time?: string[];
    pressure_msl?: Array<NullableNumber>;
    precipitation?: Array<NullableNumber>;
    wind_gusts_10m?: Array<NullableNumber>;
  } | null;
  daily?: {
    temperature_2m_max?: Array<NullableNumber>;
    temperature_2m_min?: Array<NullableNumber>;
    precipitation_sum?: Array<NullableNumber>;
    wind_gusts_10m_max?: Array<NullableNumber>;
  } | null;
};

const WEATHER_CACHE_TTL_MS = 15 * 60_000;
const WEATHER_CACHE_LIMIT = 200;
const weatherCache = new Map<string, { at: number; value: RepeaterWeather }>();

const COMPASS_POINTS = [
  'N', 'NNE', 'NE', 'ENE', 'E', 'ESE', 'SE', 'SSE',
  'S', 'SSW', 'SW', 'WSW', 'W', 'WNW', 'NW', 'NNW',
];

function finite(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function nullableNumbers(value: unknown): Array<number | null> {
  return Array.isArray(value) ? value.map(finite) : [];
}

function round(value: number, digits: number): number {
  const factor = 10 ** digits;
  return Math.round(value * factor) / factor;
}

function currentHourIndex(times: readonly string[], currentTime: string | undefined): number {
  if (!currentTime) return -1;
  const hour = currentTime.slice(0, 13);
  return times.findIndex(time => time.slice(0, 13) === hour);
}

function sumFrom(values: ReadonlyArray<number | null>, start: number, length: number): number | null {
  const window = values.slice(start, start + length).filter((value): value is number => value !== null);
  if (window.length === 0) return null;
  return round(window.reduce((total, value) => total + value, 0), 2);
}

function maxFrom(values: ReadonlyArray<number | null>, start: number, length: number): number | null {
  const window = values.slice(start, start + length).filter((value): value is number => value !== null);
  if (window.length === 0) return null;
  return Math.max(...window);
}

/** WMO weather interpretation codes, grouped the way the forecast reports them. */
export function weatherLabel(code: number | null): string {
  if (code === null) return 'Unknown';
  if (code === 0) return 'Clear sky';
  if (code === 1) return 'Mainly clear';
  if (code === 2) return 'Partly cloudy';
  if (code === 3) return 'Overcast';
  if (code === 45 || code === 48) return 'Fog';
  if (code >= 51 && code <= 57) return 'Drizzle';
  if (code >= 61 && code <= 67) return 'Rain';
  if (code >= 71 && code <= 77) return 'Snow';
  if (code >= 80 && code <= 82) return 'Showers';
  if (code === 85 || code === 86) return 'Snow showers';
  if (code >= 95) return 'Thunderstorm';
  return 'Mixed conditions';
}

export function windDirectionLabel(degrees: number | null): string | null {
  if (degrees === null || !Number.isFinite(degrees)) return null;
  const normalized = ((degrees % 360) + 360) % 360;
  return COMPASS_POINTS[Math.round(normalized / 22.5) % 16] ?? 'N';
}

export function pressureTrendLabel(delta: number | null): string {
  if (delta === null || !Number.isFinite(delta)) return 'No 3h trend';
  if (Math.abs(delta) < 0.3) return 'Steady over 3h';
  return `${delta < 0 ? 'Falling' : 'Rising'} ${Math.abs(delta).toFixed(1)} hPa/3h`;
}

export function buildWeatherUrl(latitude: number, longitude: number): string {
  const url = new URL('https://api.open-meteo.com/v1/forecast');
  url.searchParams.set('latitude', latitude.toFixed(3));
  url.searchParams.set('longitude', longitude.toFixed(3));
  url.searchParams.set('current', 'temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,weather_code,cloud_cover,pressure_msl,wind_speed_10m,wind_direction_10m,wind_gusts_10m');
  url.searchParams.set('hourly', 'pressure_msl,precipitation,wind_gusts_10m');
  url.searchParams.set('daily', 'temperature_2m_max,temperature_2m_min,precipitation_sum,wind_gusts_10m_max');
  url.searchParams.set('timezone', 'Europe/London');
  url.searchParams.set('forecast_days', '2');
  url.searchParams.set('temperature_unit', 'celsius');
  url.searchParams.set('wind_speed_unit', 'mph');
  url.searchParams.set('precipitation_unit', 'mm');
  return url.toString();
}

export function isOpenMeteoResponse(value: unknown): value is OpenMeteoResponse {
  if (!value || typeof value !== 'object') return false;
  const record = value as Record<string, unknown>;
  return typeof record.current === 'object' && record.current !== null;
}

/** Reduce an Open-Meteo response to the values shown on the page. */
export function normaliseWeather(payload: OpenMeteoResponse): RepeaterWeather | null {
  const current = payload.current;
  const temperatureC = finite(current?.temperature_2m);
  if (temperatureC === null) return null;

  const hourly = payload.hourly;
  const times = Array.isArray(hourly?.time) ? hourly.time : [];
  const pressure = nullableNumbers(hourly?.pressure_msl);
  const precipitation = nullableNumbers(hourly?.precipitation);
  const gusts = nullableNumbers(hourly?.wind_gusts_10m);
  const index = currentHourIndex(times, current?.time);
  const pressureNow = finite(current?.pressure_msl) ?? (index >= 0 ? pressure[index] ?? null : null);
  const pressureThen = index >= 3 ? pressure[index - 3] ?? null : null;
  const windowStart = index >= 0 ? index : null;

  return {
    observedAt: typeof current?.time === 'string' ? current.time : null,
    temperatureC,
    apparentC: finite(current?.apparent_temperature),
    humidityPct: finite(current?.relative_humidity_2m),
    pressureHpa: pressureNow,
    pressureTrendHpa: pressureNow !== null && pressureThen !== null
      ? round(pressureNow - pressureThen, 2)
      : null,
    windMph: finite(current?.wind_speed_10m),
    gustMph: finite(current?.wind_gusts_10m),
    windDirectionDeg: finite(current?.wind_direction_10m),
    cloudCoverPct: finite(current?.cloud_cover),
    precipitationMm: finite(current?.precipitation),
    weatherCode: finite(current?.weather_code),
    highC: finite(payload.daily?.temperature_2m_max?.[0]),
    lowC: finite(payload.daily?.temperature_2m_min?.[0]),
    rainNext24hMm: windowStart === null ? null : sumFrom(precipitation, windowStart, 24),
    maxGustNext24hMph: windowStart === null ? null : maxFrom(gusts, windowStart, 24),
  };
}

/** Fetch and cache local conditions for a public repeater position. */
export async function loadRepeaterWeather(latitude: number, longitude: number, signal?: AbortSignal): Promise<RepeaterWeather> {
  const key = `${latitude.toFixed(3)},${longitude.toFixed(3)}`;
  const cached = weatherCache.get(key);
  if (cached && Date.now() - cached.at < WEATHER_CACHE_TTL_MS) return cached.value;

  const payload = await fetchJson<OpenMeteoResponse>(
    buildWeatherUrl(latitude, longitude),
    { signal },
    { timeoutMs: 8_000, maxBytes: 256 * 1024, validate: isOpenMeteoResponse },
  );
  const value = normaliseWeather(payload);
  if (!value) throw new Error('The weather response did not include a current temperature');

  if (weatherCache.size >= WEATHER_CACHE_LIMIT) {
    const oldest = weatherCache.keys().next().value;
    if (oldest !== undefined) weatherCache.delete(oldest);
  }
  weatherCache.set(key, { at: Date.now(), value });
  return value;
}
