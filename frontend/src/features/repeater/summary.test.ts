import assert from 'node:assert/strict';
import test from 'node:test';
import { median, quantile, summariseRepeaterSignal } from './summary.js';

test('median and quantile handle odd, even and empty samples', () => {
  assert.equal(median([]), null);
  assert.equal(median([3, 1, 2]), 2);
  assert.equal(median([4, 1, 3, 2]), 2.5);
  const p90 = quantile([1, 2, 3, 4], 0.9);
  assert.ok(p90 !== null && Math.abs(p90 - 3.7) < 1e-9);
});

test('summary keeps receptions separate from packets the repeater originated', () => {
  const alpha = 'a'.repeat(64);
  const beta = 'b'.repeat(64);
  const summary = summariseRepeaterSignal(
    [
      { peer_id: alpha, peer_name: 'Alpha', itm_path_loss_db: 132.4, recent_count_72h: 14 },
      { peer_id: beta, peer_name: null, itm_path_loss_db: 121.8, recent_count_72h: 2 },
      { peer_id: 'c'.repeat(64), peer_name: 'Gamma', itm_path_loss_db: null, recent_count_72h: 30 },
    ],
    [
      { src_node_id: 'd'.repeat(64), rssi: -108, snr: 9.5, hop_count: 3 },
      { src_node_id: 'e'.repeat(64), rssi: -92, snr: null, hop_count: 5 },
      { src_node_id: alpha, rssi: null, snr: 3.5, hop_count: null },
      { src_node_id: 'f'.repeat(64), rssi: -100, snr: 6.5, hop_count: 4 },
    ],
    alpha,
  );

  assert.equal(summary.packets, 3);
  assert.equal(summary.snrSamples, 2);
  assert.equal(summary.rssiSamples, 3);
  assert.equal(summary.medianSnrDb, 8);
  assert.equal(summary.medianRssiDbm, -100);
  assert.equal(summary.medianHops, 4);
  assert.equal(summary.maxHops, 5);
  assert.equal(summary.linkCount, 3);
  assert.equal(summary.activeLinks, 2);
  assert.ok(summary.medianLossDb !== null && Math.abs(summary.medianLossDb - 127.1) < 1e-9);
  assert.equal(summary.bestLink?.peerId, beta);
  assert.equal(summary.bestLink?.lossDb, 121.8);
});
