const assert = require('node:assert/strict');
const { createHash, createHmac } = require('node:crypto');
const test = require('node:test');
const createRegionMac = require('../dist/regions/regionMac.node');

test('reused region keys produce the HMAC-SHA256 transport code on every call', () => {
  const probes = Array.from({ length: 32 }, (_, i) => {
    const key = createHash('sha256').update(String(i)).digest().subarray(0, 16);
    return { key, code: createRegionMac(key) };
  });
  for (const length of [0, 1, 55, 56, 63, 64, 65, 255, 513, 63, 1]) {
    const message = Buffer.alloc(length, length & 255);
    for (const { key, code } of probes) {
      assert.equal(code(message), createHmac('sha256', key).update(message).digest().readUInt16LE());
    }
  }
});

test('invalid arguments are rejected before reusing the context', () => {
  assert.throws(() => createRegionMac());
  assert.throws(() => createRegionMac('wrong'));
  assert.throws(() => createRegionMac(Buffer.alloc(15)));
  const key = Buffer.alloc(16);
  const code = createRegionMac(key);
  assert.throws(() => code());
  assert.throws(() => code({}));
  assert.equal(code(Buffer.alloc(0)), createHmac('sha256', key).digest().readUInt16LE());
});
