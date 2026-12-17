import assert from 'node:assert/strict';
import test from 'node:test';
import { describeSignalHealth, signalBand, summarizeLinks, summarizeSignalHealth } from './repeaterSignalHealth.js';

test('empty history reports unknown rather than zeros', () => {
  const health = summarizeSignalHealth([]);
  assert.equal(health.samples, 0);
  assert.equal(health.band, 'unknown');
  assert.equal(health.snrMedian, null);
  assert.equal(health.hopMedian, null);
  assert.match(describeSignalHealth(health), /Not enough packets/);
});

test('medians and percentiles come from the samples that carry the field', () => {
  const health = summarizeSignalHealth([
    { rssi: -100, snr: -12, hop_count: 1 },
    { rssi: -90, snr: -4, hop_count: 2 },
    { rssi: -80, snr: 3, hop_count: 3 },
    { rssi: -70, snr: 9, hop_count: 1 },
    { rssi: -60, snr: 14, hop_count: 4 },
  ]);
  assert.equal(health.samples, 5);
  assert.equal(health.snrSamples, 5);
  assert.equal(health.snrMedian, 3);
  assert.equal(health.rssiMedian, -80);
  assert.equal(health.hopMedian, 2);
  assert.equal(health.hopMax, 4);
  assert.equal(health.band, 'workable');
  // 3 of 5 samples at or above 0 dB is not the same as "strong" coverage.
  assert.equal(health.strongShare, 0.6);
});

test('null and missing fields are ignored, not coerced to zero', () => {
  const health = summarizeSignalHealth([
    { rssi: -95, snr: null, hop_count: null },
    { rssi: null, snr: 6, hop_count: 2 },
    {},
  ]);
  assert.equal(health.samples, 3);
  assert.equal(health.snrSamples, 1);
  assert.equal(health.rssiSamples, 1);
  assert.equal(health.hopSamples, 1);
  assert.equal(health.snrMedian, 6);
  assert.equal(health.rssiMedian, -95);
  assert.equal(health.hopMedian, 2);
  assert.equal(health.band, 'strong');
});

test('band thresholds follow the documented SNR bands', () => {
  assert.equal(signalBand(null), 'unknown');
  assert.equal(signalBand(5), 'strong');
  assert.equal(signalBand(4.9), 'workable');
  assert.equal(signalBand(-5), 'workable');
  assert.equal(signalBand(-5.1), 'marginal');
});

test('a single sample is its own median and max', () => {
  const health = summarizeSignalHealth([{ rssi: -110, snr: -9, hop_count: 7 }]);
  assert.equal(health.rssiMedian, -110);
  assert.equal(health.snrMedian, -9);
  assert.equal(health.hopMedian, 7);
  assert.equal(health.hopP90, 7);
  assert.equal(health.hopMax, 7);
  assert.equal(health.band, 'marginal');
});

test('percentiles interpolate across a multi-sample range', () => {
  const health = summarizeSignalHealth([
    { rssi: -100, snr: -20, hop_count: 1 },
    { rssi: -90, snr: -10, hop_count: 2 },
    { rssi: -80, snr: 0, hop_count: 3 },
    { rssi: -70, snr: 10, hop_count: 4 },
    { rssi: -60, snr: 20, hop_count: 5 },
  ]);
  // (n-1) * f interpolation: p10 of 1..5 = 1 + 0.4 * (2 - 1), p90 = 4 + 0.6 * (5 - 4).
  assert.equal(health.hopP90, 4.6);
  assert.equal(health.snrP10, -16);
  assert.equal(health.rssiP10, -96);
  // Only the two positive samples clear "above 0 dB"; 0 dB does not.
  assert.equal(health.strongShare, 0.4);
});

test('a zero dB sample alone is not counted as above 0 dB', () => {
  const health = summarizeSignalHealth([{ rssi: -80, snr: 0, hop_count: 2 }]);
  assert.equal(health.strongShare, 0);
  assert.equal(health.band, 'workable');
});

test('the verdict names the band, the SNR and the hop depth', () => {
  const health = summarizeSignalHealth([
    { rssi: -70, snr: 8, hop_count: 1 },
    { rssi: -72, snr: 6, hop_count: 1 },
  ]);
  const text = describeSignalHealth(health);
  assert.match(text, /^Strong/);
  assert.match(text, /median SNR 7\.0 dB/);
  assert.match(text, /median 1 hop\b/);
});

test('confirmed links count activity and predicted loss separately', () => {
  const health = summarizeLinks([
    { itm_path_loss_db: 118.5, recent_count_72h: 12 },
    { itm_path_loss_db: 131.2, recent_count_72h: 0 },
    { itm_path_loss_db: null, recent_count_72h: 3 },
    { recent_count_72h: null },
  ]);
  assert.equal(health.total, 4);
  assert.equal(health.active72h, 2);
  assert.equal(health.medianLossDb, 124.85);
  assert.equal(health.bestLossDb, 118.5);
});

test('no confirmed links yields no link metrics rather than zeros', () => {
  const health = summarizeLinks([]);
  assert.equal(health.total, 0);
  assert.equal(health.active72h, 0);
  assert.equal(health.medianLossDb, null);
  assert.equal(health.bestLossDb, null);
});
