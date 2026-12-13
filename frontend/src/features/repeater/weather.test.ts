import assert from 'node:assert/strict';
import test from 'node:test';
import {
  buildWeatherUrl,
  normaliseWeather,
  pressureTrendLabel,
  weatherLabel,
  windDirectionLabel,
  type OpenMeteoResponse,
} from './weather.js';

test('weather labels cover the WMO groups the forecast returns', () => {
  assert.equal(weatherLabel(null), 'Unknown');
  assert.equal(weatherLabel(0), 'Clear sky');
  assert.equal(weatherLabel(2), 'Partly cloudy');
  assert.equal(weatherLabel(45), 'Fog');
  assert.equal(weatherLabel(61), 'Rain');
  assert.equal(weatherLabel(80), 'Showers');
  assert.equal(weatherLabel(95), 'Thunderstorm');
});

test('normaliseWeather derives the pressure trend and next-24h totals', () => {
  const payload: OpenMeteoResponse = {
    current: {
      time: '2026-12-13T14:30',
      temperature_2m: 7.4,
      apparent_temperature: 5.9,
      relative_humidity_2m: 81,
      pressure_msl: 1009.8,
      precipitation: 0.2,
      weather_code: 61,
      cloud_cover: 92,
      wind_speed_10m: 12.3,
      wind_gusts_10m: 24.1,
      wind_direction_10m: 245,
    },
    hourly: {
      time: ['2026-12-13T11:00', '2026-12-13T12:00', '2026-12-13T13:00', '2026-12-13T14:00', '2026-12-13T15:00'],
      pressure_msl: [1012.0, 1011.4, 1010.6, 1009.8, 1009.2],
      precipitation: [0, 0, 0.2, 0.4, 0.6],
      wind_gusts_10m: [18, 20, 22, 24, 25],
    },
    daily: {
      temperature_2m_max: [8.6],
      temperature_2m_min: [2.9],
      precipitation_sum: [1.4],
      wind_gusts_10m_max: [31],
    },
  };

  const weather = normaliseWeather(payload);
  assert.ok(weather);
  assert.equal(weather.observedAt, '2026-12-13T14:30');
  assert.equal(weather.temperatureC, 7.4);
  assert.equal(weather.pressureHpa, 1009.8);
  assert.equal(weather.pressureTrendHpa, -2.2);
  assert.equal(weather.rainNext24hMm, 1);
  assert.equal(weather.maxGustNext24hMph, 25);
  assert.equal(weather.highC, 8.6);
  assert.equal(weather.lowC, 2.9);
  assert.equal(weather.humidityPct, 81);
});

test('normaliseWeather rejects a response without a current temperature', () => {
  assert.equal(normaliseWeather({ current: {} }), null);
});

test('buildWeatherUrl pins the units and UK time zone', () => {
  const url = new URL(buildWeatherUrl(54.5, -1.25));
  assert.equal(url.origin, 'https://api.open-meteo.com');
  assert.equal(url.pathname, '/v1/forecast');
  assert.equal(url.searchParams.get('latitude'), '54.500');
  assert.equal(url.searchParams.get('longitude'), '-1.250');
  assert.equal(url.searchParams.get('timezone'), 'Europe/London');
  assert.equal(url.searchParams.get('wind_speed_unit'), 'mph');
  assert.equal(url.searchParams.get('precipitation_unit'), 'mm');
});

test('wind directions use sixteen compass points', () => {
  assert.equal(windDirectionLabel(0), 'N');
  assert.equal(windDirectionLabel(90), 'E');
  assert.equal(windDirectionLabel(225), 'SW');
  assert.equal(windDirectionLabel(359), 'N');
  assert.equal(windDirectionLabel(null), null);
});

test('pressure trend labels stay descriptive without interpreting the weather', () => {
  assert.equal(pressureTrendLabel(null), 'No 3h trend');
  assert.equal(pressureTrendLabel(0.1), 'Steady over 3h');
  assert.equal(pressureTrendLabel(-1.24), 'Falling 1.2 hPa/3h');
  assert.equal(pressureTrendLabel(2.5), 'Rising 2.5 hPa/3h');
});
