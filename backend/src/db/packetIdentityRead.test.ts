import { mockRuntimeQuery } from './fixtures/mockRuntimeQuery.js';
import assert from 'node:assert/strict';
import test from 'node:test';
import { getRecentMessages, getRecentPackets } from '../repositories/packetReads.js';
import { packetIdentityKeySql, packetIdentityReadAuthority } from './packetIdentityRead.js';

test('packet identity read helper validates authority and aliases', () => {
  assert.equal(packetIdentityReadAuthority({}), 'uid');
  assert.equal(packetIdentityReadAuthority({ PACKET_IDENTITY_READ_AUTHORITY: 'hash' }), 'hash');
  assert.throws(
    () => packetIdentityReadAuthority({ PACKET_IDENTITY_READ_AUTHORITY: 'legacy' }),
    /must be "uid" or "hash"/,
  );
  assert.equal(packetIdentityKeySql('p', 'hash'), 'p.packet_hash');
  assert.equal(
    packetIdentityKeySql('p', 'uid'),
    "UPPER(COALESCE(encode(p.packet_uid, 'hex'), p.packet_hash))",
  );
  assert.throws(() => packetIdentityKeySql('p; DROP TABLE mesh.packets', 'uid'), /unsafe SQL alias/);
});

test('recent readers switch identity authority without changing the public hash field', async (t) => {
  const calls: string[] = [];
  mockRuntimeQuery(t, async (sql: string) => {
    calls.push(String(sql));
    return { rows: [] };
  });
  const previous = process.env['PACKET_IDENTITY_READ_AUTHORITY'];
  try {
    process.env['PACKET_IDENTITY_READ_AUTHORITY'] = 'uid';
    await getRecentPackets(3, 'ukmesh');
    const packets = calls.at(-1)!;
    assert.match(packets, /UPPER\(COALESCE\(encode\(p\.packet_uid, 'hex'\), p\.packet_hash\)\) AS identity_key/);
    assert.match(packets, /SELECT DISTINCT ON \(p\.identity_key\)/);
    assert.match(packets, /ORDER BY p\.identity_key,/);
    assert.match(packets, /SELECT\s+rp\.time, rp\.packet_hash,/);

    await getRecentMessages(3, 'ukmesh');
    assert.match(
      calls.at(-1)!,
      /DISTINCT ON \(UPPER\(COALESCE\(encode\(p\.packet_uid, 'hex'\), p\.packet_hash\)\)\)/,
    );

    process.env['PACKET_IDENTITY_READ_AUTHORITY'] = 'hash';
    await getRecentPackets(3, 'ukmesh');
    assert.match(calls.at(-1)!, /p\.packet_hash AS identity_key/);
    assert.doesNotMatch(calls.at(-1)!, /encode\(p\.packet_uid/);
  } finally {
    if (previous === undefined) delete process.env['PACKET_IDENTITY_READ_AUTHORITY'];
    else process.env['PACKET_IDENTITY_READ_AUTHORITY'] = previous;
  }
});

test('the slim public feed scopes its sort memory to the query transaction', async t => {
  const commands: string[] = [];
  let failRead = false;
  mockRuntimeQuery(t, async sql => {
    commands.push(sql);
    if (failRead && sql.startsWith('/* ukmesh:packets-recent */')) throw new Error('read failed');
    return { rows: [] };
  });

  await getRecentPackets(200, 'ukmesh', undefined, 'slim');
  assert.equal(commands.length, 4);
  assert.match(commands[0]!, /BEGIN$/);
  assert.match(commands[1]!, /set_config\('work_mem',[\s\S]*6144[\s\S]*true\)/);
  assert.match(commands[2]!, /^\/\* ukmesh:packets-recent \*\//);
  assert.match(commands[3]!, /COMMIT$/);

  commands.length = 0;
  failRead = true;
  await assert.rejects(getRecentPackets(200, 'ukmesh', undefined, 'slim'), /read failed/);
  assert.match(commands.at(-1)!, /ROLLBACK$/);

  failRead = false;
  commands.length = 0;
  await getRecentPackets(200, 'ukmesh', 'synthetic-observer', 'slim');
  await getRecentPackets(200, 'ukmesh', undefined, 'full');
  assert.equal(commands.length, 2);
  assert.ok(commands.every(sql => sql.startsWith('/* ukmesh:packets-recent */')));
});
