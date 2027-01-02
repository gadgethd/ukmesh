import assert from 'node:assert/strict';
import test from 'node:test';
import { deviceConfig } from './config.js';

const production = {
  UKMESH_DEVICE_ENV: 'production',
  UKMESH_DEVICE_ORIGIN: 'https://www.ukmesh.com',
  UKMESH_DEVICE_TEMPORARY: 'false',
  MQTT_SELF_ENROLLMENT: 'false',
};

test('selecting the permanent network leaves each signed service opt-in', () => {
  const site = deviceConfig(production);
  assert.equal(site.production, true);
  assert.equal(site.network, 'ukmesh');
  assert.equal(site.registration, false);
  assert.equal(site.transport, false);
  assert.equal(site.operator, false);
  assert.equal(site.promotion, false);
  assert.equal(site.migration, false);
});

test('signed signup uses the documented account, verification and gateway defaults', () => {
  const site = deviceConfig({
    ...production,
    UKMESH_DEVICE_MQTT: 'true',
    UKMESH_DEVICE_REGISTRATION: 'true',
  });
  assert.equal(site.transport, true);
  assert.equal(site.registration, true);
  assert.equal(site.promotion, false);
  assert.equal(site.operator, false);

  // Keep these in sync with the defaults in docs/device-observers/runbook.md.
  assert.equal(site.starts, 5);
  assert.equal(site.daily, 3);
  assert.equal(site.devices, 5);
  assert.equal(site.global, 50);
  assert.equal(site.challengeMs, 600_000);
  assert.equal(site.maturityMs, 7 * 24 * 60 * 60 * 1000);
  assert.equal(site.sessions, 128);
  assert.equal(site.keyBudget, 180);
  assert.equal(site.ownerBudget, 540);
  assert.equal(site.maxRows, 5_000_000);
});
