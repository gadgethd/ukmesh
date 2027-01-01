import assert from 'node:assert/strict';
import { createCipheriv, createHash, createHmac } from 'node:crypto';
import test from 'node:test';
import { cachePublicPacketChecks, publicChannelCheck } from './publicChannelCheck.js';

function packet(sender: string) {
  const key = createHash('sha256').update('#example').digest().subarray(0, 16);
  const hash = createHash('sha256').update(key).digest('hex').slice(0, 2).toUpperCase();
  const plain = Buffer.alloc(96);
  plain.writeUInt32LE(Math.floor(Date.now() / 1000) - 60);
  plain.write(`${sender}: hello @someone a@example.com https://example.com 01234 567890`, 5);
  const cipher = createCipheriv('aes-128-ecb', key, null).setAutoPadding(false);
  const data = Buffer.concat([cipher.update(plain), cipher.final()]);
  const mac = createHmac('sha256', Buffer.concat([key, Buffer.alloc(16)])).update(data).digest('hex').slice(0, 4);
  return { raw: '1500' + hash + mac + data.toString('hex'), hash };
}

test('only verified public hashtags produce sanitized matches', () => {
  const check = publicChannelCheck('#example');
  const { raw, hash } = packet('sender');
  const match = check(raw, hash);
  assert.ok(match && match !== 'excluded');
  assert.equal(match.channel, '#example');
  assert.equal(match.sample, 'hello [mention] [email] [link] [number]');
  assert.equal(publicChannelCheck('#Example')(raw, hash), undefined);
  assert.equal(check(raw.slice(0, 6) + (raw[6] === '0' ? '1' : '0') + raw.slice(7), hash), undefined);
  assert.equal(check(packet('sender🚫').raw, hash), 'excluded');
});

test('packet cache isolates collisions, remembers misses and exclusions and expires', () => {
  let calls = 0;
  let now = 0;
  const check = cachePublicPacketChecks(raw => {
    calls++;
    if (raw === 'ffff') return 'excluded';
    if (raw === 'abcd') return { channel: '#example', digest: 'digest', sample: 'sample' };
    return undefined;
  }, () => now);
  const first = check('abcd', '01');
  assert.ok(first && first !== 'excluded');
  first.channel = 'changed';
  check('ABCD', '01');
  assert.equal(calls, 1);
  assert.deepEqual(check('abcd', '01'), { channel: '#example', digest: 'digest', sample: 'sample' });
  for (let i = 0; i < 2; i++) {
    assert.equal(check('1234', '01'), undefined);
    assert.equal(check('ffff', '01'), 'excluded');
    check('abcd', '02');
  }
  assert.equal(calls, 4);
  now += 3600000;
  check('abcd', '01');
  assert.equal(calls, 5);
});

test('oldest unused packet is evicted at the entry limit', () => {
  let calls = 0;
  const check = cachePublicPacketChecks(() => { calls++; return undefined; });
  for (let i = 0; i <= 2048; i++) check(i.toString(16).padStart(4, '0'), '00');
  check('0800', '00');
  assert.equal(calls, 2049);
  check('0000', '00');
  assert.equal(calls, 2050);
});
