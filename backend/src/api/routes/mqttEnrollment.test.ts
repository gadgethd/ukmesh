import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import test from 'node:test';
import express, { Router } from 'express';
import { registerMqttEnrollment } from './mqttEnrollment.js';
import type { OwnerSession } from '../../owner/ownerSession.js';

test('MQTT enrollment identifies the validated owner and rejects a changed account', async t => {
  const oldOrigin = process.env['MQTT_ENROLLMENT_ORIGIN'];
  const oldEnabled = process.env['MQTT_SELF_ENROLLMENT'];
  const oldMode = process.env['OWNER_ACL_MODE'];
  const origin = 'https://ukmesh.test';
  process.env['MQTT_ENROLLMENT_ORIGIN'] = origin;
  process.env['MQTT_SELF_ENROLLMENT'] = 'true';
  process.env['OWNER_ACL_MODE'] = 'apply';
  t.after(() => {
    if (oldOrigin === undefined) delete process.env['MQTT_ENROLLMENT_ORIGIN'];
    else process.env['MQTT_ENROLLMENT_ORIGIN'] = oldOrigin;
    if (oldEnabled === undefined) delete process.env['MQTT_SELF_ENROLLMENT'];
    else process.env['MQTT_SELF_ENROLLMENT'] = oldEnabled;
    if (oldMode === undefined) delete process.env['OWNER_ACL_MODE'];
    else process.env['OWNER_ACL_MODE'] = oldMode;
  });

  let owner: OwnerSession | null = null;
  let revoked = false;
  const router = Router();
  const stop = registerMqttEnrollment(router, {
    getOwnerSession: () => owner,
    requireOwnerSession: async (_req, res) => {
      if (revoked) {
        res.sendStatus(401);
        return null;
      }
      return ['A1'.repeat(32)];
    },
    isSecureRequest: () => true,
    verifyMqttCredentials: async () => false,
    query: async () => ({ rows: [] }),
  });
  const app = express().use(express.json()).use(router);
  const server = app.listen(0, '127.0.0.1');
  t.after(() => { stop(); server.close(); });
  await once(server, 'listening');
  const base = 'http://127.0.0.1:' + (server.address() as AddressInfo).port + '/mqtt-enrollment/';
  const options = () => fetch(base + 'options');
  const start = (expectedOwner: string | null) => fetch(base + 'start', {
    method: 'POST', headers: { Origin: origin, 'Content-Type': 'application/json' },
    body: JSON.stringify({ expectedOwner, publicKey: 'B2'.repeat(32) }),
  });

  assert.deepEqual(await (await options()).json(), { enabled: true, existingOwner: false });
  assert.equal((await start('fixture-owner')).status, 401);
  owner = { v: 4, mqttUsername: 'fixture-owner', sid: '11111111-1111-4111-8111-111111111111', exp: Date.now() + 30_000, gen: 0 };
  assert.deepEqual(await (await options()).json(), { enabled: true, existingOwner: true, ownerUsername: 'fixture-owner' });
  assert.equal((await start(null)).status, 401);
  assert.equal((await start('another-owner')).status, 401);
  revoked = true;
  assert.equal((await options()).status, 401);
  assert.equal((await start('fixture-owner')).status, 401);
});
