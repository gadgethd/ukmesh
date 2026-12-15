import assert from 'node:assert/strict';
import test from 'node:test';
import { feedConnectionStatus } from './feedState.js';

test('connection status uses socket state and cache independently of traffic age', () => {
  const now = 100_000;
  assert.equal(feedConnectionStatus('connected', now - 5_000, false, now), 'live');
  assert.equal(feedConnectionStatus('connected', now - 90_000, true, now), 'connected-quiet');
  assert.equal(feedConnectionStatus('connecting', null, true, now), 'reconnecting');
  assert.equal(feedConnectionStatus('disconnected', null, true, now), 'offline-cached');
  assert.equal(feedConnectionStatus('disconnected', null, false, now), 'offline');
});
