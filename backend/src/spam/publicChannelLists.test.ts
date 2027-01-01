import assert from 'node:assert/strict';
import test from 'node:test';
import { createHash } from 'node:crypto';
import {
  ChannelListParseError,
  deriveHashtagSecret,
  normalizeChannelEntry,
  normalizeChannelEntries,
  parseChannelListLines,
  parseLegacyHashtags,
  publishedRegistryEntries,
} from './publicChannelLists.js';

test('hashtag secrets are the first 16 bytes of SHA-256 over the exact tag', () => {
  const secret = deriveHashtagSecret('#ukmesh');
  assert.equal(secret.length, 16);
  assert.equal(secret.toString('hex'), createHash('sha256').update('#ukmesh').digest('hex').slice(0, 32));
  assert.notDeepEqual(deriveHashtagSecret('#Example'), deriveHashtagSecret('#example'));
});

test('parses hashtag lines, two-column text, CSV headers and JSON Lines', () => {
  const explicit = 'aa'.repeat(16);
  const entries = [...parseChannelListLines([
    '# comment line',
    '// ignored',
    '; also ignored',
    '#ukmesh',
    `#regional,${explicit}`,
    `Public\t${'bb'.repeat(16)}`,
  ])];
  assert.deepEqual(entries, [
    { name: '#ukmesh' },
    { name: '#regional', secretHex: explicit },
    { name: 'Public', secretHex: 'bb'.repeat(16) },
  ]);

  const csv = [...parseChannelListLines([
    'name,secret',
    `#alpha,${'cc'.repeat(16)}`,
    '#beta,',
  ])];
  assert.deepEqual(csv, [
    { name: '#alpha', secretHex: 'cc'.repeat(16) },
    { name: '#beta' },
  ]);

  const jsonl = [...parseChannelListLines([
    '{"name":"#gamma"}',
    '{"label":"Public","key":"' + 'dd'.repeat(16) + '"}',
    '{"hashtag":"#delta"}',
  ])];
  assert.deepEqual(jsonl, [
    { name: '#gamma' },
    { name: 'Public', secretHex: 'dd'.repeat(16) },
    { name: '#delta' },
  ]);

  const jsonArray = [...parseChannelListLines([
    '[',
    '  {"name":"#epsilon"},',
    '  {"name":"#zeta"}',
    ']',
  ])];
  assert.deepEqual(jsonArray, [{ name: '#epsilon' }, { name: '#zeta' }]);
});

test('list parse errors identify the line instead of silently skipping it', () => {
  assert.throws(() => [...parseChannelListLines(['#ok', 'not a valid line at all extra'])], (error: unknown) => {
    assert.ok(error instanceof ChannelListParseError);
    assert.equal(error.line, 2);
    return true;
  });
});

test('normalization validates names/secrets and derives fingerprints and channel bytes', () => {
  const derived = normalizeChannelEntry({ name: '#ukmesh' }, 'operator');
  assert.equal(derived.kind, 'operator');
  assert.equal(derived.hashtag, true);
  assert.equal(derived.secretHex, deriveHashtagSecret('#ukmesh').toString('hex'));
  assert.equal(derived.fingerprint.length, 32);
  assert.equal(derived.channelHash, derived.fingerprint[0]);

  const explicit = normalizeChannelEntry({ name: 'Public', secretHex: 'AB'.repeat(16) }, 'published');
  assert.equal(explicit.kind, 'published');
  assert.equal(explicit.hashtag, false);
  assert.equal(explicit.secretHex, 'ab'.repeat(16));

  assert.throws(() => normalizeChannelEntry({ name: 'Public' }, 'published'), /32-hex secret/);
  assert.throws(() => normalizeChannelEntry({ name: '#bad tag' }, 'operator'), /32-hex secret/);
  assert.throws(() => normalizeChannelEntry({ name: 'bad\u0000name', secretHex: 'aa'.repeat(16) }, 'operator'), /control/);
  assert.throws(() => normalizeChannelEntry({ name: 'x'.repeat(65), secretHex: 'aa'.repeat(16) }, 'operator'), /too long/);
});

test('invalid rows can be collected instead of aborting the whole import', () => {
  const errors: ChannelListParseError[] = [];
  const entries = [...normalizeChannelEntries([
    { name: '#good' },
    { name: 'missing-secret' },
    { name: '#also-good' },
  ], 'operator', errors, 20)];
  assert.deepEqual(entries.map((entry) => entry.name), ['#good', '#also-good']);
  assert.equal(errors.length, 1);
  assert.match(errors[0]!.message, /32-hex secret/);
});

test('legacy hashtag setting accepts only valid hashtags and keeps case', () => {
  assert.deepEqual(parseLegacyHashtags(' #one , invalid ,#Two, #three '), [
    { name: '#one' },
    { name: '#Two' },
    { name: '#three' },
  ]);
  assert.deepEqual(parseLegacyHashtags(''), []);
});

test('the committed documented public channel list is importable as a published source', () => {
  const entries = publishedRegistryEntries();
  assert.ok(entries.length > 0);
  assert.ok(entries.every((entry) => typeof entry.name === 'string' && /^[0-9a-f]{32}$/i.test(entry.secretHex ?? '')));
});
