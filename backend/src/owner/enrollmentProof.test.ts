import test from 'node:test';
import assert from 'node:assert/strict';
import { enrollmentPassword, newEnrollment, verifyEnrollmentSignature } from './enrollmentProof.js';

// MeshCore-MQTT lib/ed25519, synthetic seed containing bytes 0..31.
const key = '03a107bff3ce10be1d70dd18e74bc09967e4d6309ba50d5f1ddc8664125531b8';
const sig = '80579bfd6bf783935a458e20424e21c0ef6609f124003be77af3115c2cf65d91d0d42025094cd3b8ac00b9fed0d78478bdd16b140ffd00194ce7eff7f94a3d00';
test('verify a USB firmware proof and bind it to the issued challenge', async () => {
  assert.equal(await verifyEnrollmentSignature(key, 'a'.repeat(64), sig), true);
  assert.equal(await verifyEnrollmentSignature(key, 'b'.repeat(64), sig), false);
  assert.equal(await verifyEnrollmentSignature('01' + '00'.repeat(31), 'a'.repeat(64), sig), false);
});

test('new passwords use 144 bits and pending legacy deliveries keep their original format', () => {
  const a = newEnrollment('https://ukmesh.test', key, null, 'test-station');
  const b = newEnrollment('https://ukmesh.test', key, null, 'test-station');
  assert.equal(a.username, 'obs.test-station');
  const salt = 'v2:' + 'a'.repeat(64);
  const password = enrollmentPassword(a.session, salt);
  assert.match(password, /^[A-Za-z0-9_-]{24}$/);
  assert.notEqual(password, enrollmentPassword(b.session, salt));
  assert.equal(password, enrollmentPassword(a.session, salt));
  assert.equal(enrollmentPassword(a.session, 'a'.repeat(64)).length, 43);
});
