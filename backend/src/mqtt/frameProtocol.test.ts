import assert from 'node:assert/strict';
import test from 'node:test';
import { parseFrameProtocol } from './frameProtocol.js';

const ANON_REQ = '1C12C8000080303B60A54B85624FADE05FDDB2CEAA5C1E3E8B372AF1346AC45A3DD55F07BC719BBB74E4BB00C6B8C8ED0F2BDB9FAF5035AAB6';
const PATH = '211479A57B7C91F05132DF9F3E94D21222F198C7702102EE977E2E1525FE49DD9CC4EACD9239FC8A2F41';
const RESPONSE = '0509219F32C82436AD9060DE70446EABEBC77E97F3929840646A2D68BA9DEA';

test('ANON_REQ exposes destination prefix, sender public key and ciphertext length', () => {
  const fields = parseFrameProtocol(ANON_REQ);
  assert.ok(fields);
  assert.equal(fields.payloadType, 7);
  assert.equal(fields.payloadVersion, 0);
  assert.equal(fields.destinationHash, '30');
  assert.equal(fields.sourceHash, null);
  assert.equal(fields.senderPublicKey, '3B60A54B85624FADE05FDDB2CEAA5C1E3E8B372AF1346AC45A3DD55F07BC719B');
  assert.equal(fields.ciphertextBytes, 16);
});

test('PATH exposes its encrypted L1 destination/source prefixes', () => {
  const fields = parseFrameProtocol(PATH);
  assert.ok(fields);
  assert.equal(fields.payloadType, 8);
  assert.equal(fields.destinationHash, '02');
  assert.equal(fields.sourceHash, 'EE');
  assert.equal(fields.senderPublicKey, null);
  assert.equal(fields.ciphertextBytes, 16);
});

test('RESPONSE exposes its encrypted L1 destination/source prefixes', () => {
  const fields = parseFrameProtocol(RESPONSE);
  assert.ok(fields);
  assert.equal(fields.payloadType, 1);
  assert.equal(fields.destinationHash, 'DE');
  assert.equal(fields.sourceHash, '70');
  assert.equal(fields.ciphertextBytes, 16);
});

test('malformed and non-version-1 frames do not guess fields', () => {
  assert.equal(parseFrameProtocol('0'), null);
  assert.equal(parseFrameProtocol('ZZ'), null);
  assert.equal(parseFrameProtocol('0D82AABB'), null);
  const v2 = ['44', '00000000', '00', '44450102'].join(''); // type 1, payload version 1, transport flood, no path
  const fields = parseFrameProtocol(v2);
  assert.ok(fields);
  assert.equal(fields.payloadType, 1);
  assert.equal(fields.payloadVersion, 1);
  assert.equal(fields.destinationHash, null);
  assert.equal(fields.sourceHash, null);
  assert.equal(fields.ciphertextBytes, null);
});
