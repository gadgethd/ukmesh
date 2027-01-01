import assert from 'node:assert/strict';
import test from 'node:test';
import { parseScotmeshStreamEnvelope } from './scotmeshStream.js';

const observer = 'A'.repeat(64);
const topic = `meshcore/EDI/${observer}/packets`;

function envelope(overrides: Record<string, unknown> = {}): string {
  return JSON.stringify({
    timestamp: '2027-01-01T01:10:23.979882+00:00',
    hash: 'd82169acdd9b66fc',
    origin: 'sco-edi-lochend',
    origin_id: observer,
    type: 'PACKET',
    direction: 'rx',
    len: '138',
    packet_type: '4',
    route: 'F',
    payload_len: '130',
    raw: 'ab12',
    SNR: '-4.2',
    RSSI: '-118',
    ...overrides,
  });
}

test('accepts a stream packet envelope and preserves its topic and payload', () => {
  const payload = envelope();
  const parsed = parseScotmeshStreamEnvelope(topic, payload);
  assert.deepEqual(parsed, {
    topic,
    iata: 'EDI',
    observerKey: observer,
    hash: 'D82169ACDD9B66FC',
    rawHex: 'AB12',
    payload,
  });
});

test('rejects topics outside the stream packet shape', () => {
  assert.equal(parseScotmeshStreamEnvelope(`meshcore/EDI/${observer}/status`, envelope()), null);
  assert.equal(parseScotmeshStreamEnvelope(`meshcore/EDI/${observer.slice(0, 63)}/packets`, envelope()), null);
  assert.equal(parseScotmeshStreamEnvelope(`meshcore/EDI/${'a'.repeat(64)}/packets`, envelope()), null);
  assert.equal(parseScotmeshStreamEnvelope(`meshcore/EDI/${observer}/raw`, envelope()), null);
});

test('rejects malformed or mismatched envelopes', () => {
  assert.equal(parseScotmeshStreamEnvelope(topic, 'not json'), null);
  assert.equal(parseScotmeshStreamEnvelope(topic, envelope({ raw: '' })), null);
  assert.equal(parseScotmeshStreamEnvelope(topic, envelope({ raw: 'abc' })), null);
  assert.equal(parseScotmeshStreamEnvelope(topic, envelope({ raw: 'zz' })), null);
  assert.equal(parseScotmeshStreamEnvelope(topic, envelope({ origin_id: 'B'.repeat(64) })), null);
  assert.equal(parseScotmeshStreamEnvelope(topic, envelope({ type: 'STATUS' })), null);
});

test('tolerates envelopes without optional identity fields', () => {
  const parsed = parseScotmeshStreamEnvelope(topic, envelope({ hash: undefined, origin_id: undefined, type: undefined }));
  assert.equal(parsed?.hash, null);
  assert.equal(parsed?.rawHex, 'AB12');
});
