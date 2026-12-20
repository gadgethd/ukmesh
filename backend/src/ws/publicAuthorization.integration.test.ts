import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import test from 'node:test';
import pg from 'pg';
import { Redis } from 'ioredis';
import { WebSocket } from 'ws';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.js';
import { INITIAL_STATE_COLUMNS_FORMAT, INITIAL_STATE_FORMAT_PARAMETER } from '../contracts/initialStateColumns.generated.js';

const databaseURL = process.env['TEST_INGEST_DATABASE_URL'];
const redisURL = process.env['TEST_REDIS_URL'];
const local = (url?: string) => url && ['127.0.0.1', 'localhost'].includes(new URL(url).hostname);
const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

test('F01 ready WebSocket batches and cached initial state obey current authority', {
  skip: local(databaseURL) && local(redisURL) ? false : 'loopback PG/Redis fixtures required', timeout: 40_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, databaseURL!, 'ws_public');
  const url = new URL(fixture.url);
  const pool = new pg.Pool({ connectionString: url.toString(), max: 2, options: POST_MOVE_SEARCH_PATH });
  fixture.addCleanup(() => pool.end());
  await bootstrapBaseSchemaFixture(pool);
  const observer = 'AA'.repeat(32), source = 'CC'.repeat(32);
  await pool.query(`INSERT INTO nodes(node_id, public_key, network, name) VALUES
    ($1, $1, 'teesside', 'Observer'), ($2, $2, 'teesside', 'Relay')`, [observer, 'BB'.repeat(32)]);
  process.env['DATABASE_URL'] = url.toString();
  process.env['REDIS_URL'] = redisURL;
  delete process.env['REDIS_PASSWORD'];
  process.env['WS_INITIAL_STATE_ENABLED'] = '1';
  process.env['WARMUP_NETWORKS'] = '';
  process.env['MQTT_INGEST_MODE'] = 'ram';
  const { initWebSocketServer, closeWebSocketServer } = await import('./server.js');
  const { closeDb, analyticsPool } = await import('../db/runtime.js');
  const { configureRamStore } = await import('../ram/liveStore.js');
  const pub = new Redis(redisURL!);
  await pub.ping();
  configureRamStore(pub);
  const server = http.createServer();
  const wss = initWebSocketServer(server);
  const clients: WebSocket[] = [];
  try {
    server.listen(0, '127.0.0.1'); await once(server, 'listening');
    const address = server.address(); assert.ok(address && typeof address !== 'string');
    const socketURL = `ws://127.0.0.1:${address.port}/ws?network=ukmesh`;
    const client = new WebSocket(socketURL); clients.push(client);
    const seen: string[] = [];
    client.on('message', (raw) => {
      for (const line of raw.toString().split('\n')) {
        const message = JSON.parse(line);
        if (message.type === 'packet') seen.push(message.data.packetHash);
      }
    });
    const [initial] = await once(client, 'message');
    assert.equal(JSON.parse(initial.toString()).type, 'initial_state');
    for (let attempt = 0; attempt < 100; attempt++) {
      if (Number((await pub.call('PUBSUB', 'NUMSUB', 'meshcore:live') as string[])[1]) === 1) break;
      await delay(10);
    }
    const packet = (hash: string, extra = {}) => JSON.stringify({ type: 'packet', ts: Date.now(),
      data: { id: hash, packetHash: hash, topic: `meshcore/ZZZ/${observer}/packets`,
        packetType: 5, network: 'northeast', rxNodeId: observer, srcNodeId: source,
        visibilityOk: true, isPrivate: false, ...extra } });
    for (let attempt = 0; attempt < 100 && !seen.includes('ready'); attempt++) {
      await pub.publish('meshcore:live', packet('ready')); await delay(50);
    }
    assert.ok(seen.includes('ready'), 'prove the subscribed reader can receive before changing policy');
    // A committed observation must be recoverable without a Redis notification.
    const { initializePacketPersistence, insertPacket } = await import('../db/packetPersistence.js');
    initializePacketPersistence();
    const cursors = new Map<string, string>();
    client.on('message', raw => {
      for (const line of raw.toString().split('\n')) {
        const msg = JSON.parse(line);
        if (msg.type === 'packet' && msg.cursor) cursors.set(msg.data.packetHash, msg.cursor);
      }
    });
    const write = async (hash: string, rx: string) => {
      const live = { id: crypto.randomUUID(), packetHash: hash, topic: 'meshcore/ZZZ/fixture/packets',
        network: 'teesside', rxNodeId: rx, packetType: 7, ts: Date.now() };
      await insertPacket({ ...live, rawHex: '', forwarding: { packet: live, upstreamEnvelope: {} } });
    };
    const before = '01'.repeat(32), missed = '02'.repeat(32), hidden = '03'.repeat(32);
    await write(before, source);
    for (let i = 0; i < 100 && !cursors.has(before); i++) await delay(25);
    assert.ok(cursors.has(before));
    // Identical timestamps and reverse-sorted observation UUIDs distinguish
    // admission order from a timestamp sort or the ledger's UUID dedupe order.
    const { persistEntriesCore } = await import('../db/packetBatch.js');
    const { buildPacketBatchInput } = await import('../db/packetInput.js');
    const { ingestQuery, withIngestTransaction } = await import('../db/runtime.js');
    const ordered = ['04', '05', '06'].map(prefix => prefix.repeat(32));
    const time = new Date();
    const entries = ordered.map((packetHash, index) => {
      const observationId = `00000000-0000-4000-8000-00000000000${3 - index}`;
      const live = { id: observationId, packetHash, rxNodeId: source, topic: 'meshcore/ZZZ/fixture/packets',
        network: 'teesside', packetType: 7, ts: time.getTime() };
      const input = buildPacketBatchInput({ ...live, rawHex: '', forwarding: { packet: live, upstreamEnvelope: {} } });
      return { observationId, input: { ...input, time } };
    });
    await persistEntriesCore(entries, ingestQuery, true, withIngestTransaction);
    for (let i = 0; i < 100 && !ordered.every(hash => cursors.has(hash)); i++) await delay(25);
    assert.deepEqual(seen.filter(hash => ordered.includes(hash)), ordered, 'wire order within a committed batch');
    const resumeCursor = cursors.get(ordered[2]!)!;
    await write(missed, source);
    await write(hidden, observer);
    // Frozen vo=1 and a stale WS private-name index cannot grant permission.
    await pool.query(`INSERT INTO private_node_prefixes(node_id, network, prefix_size_bytes, prefix)
      VALUES ($1, 'teesside', 1, 'AA'), ($2, 'teesside', 2, 'BBBB')`, [observer, 'BB'.repeat(32)]);
    await pool.query('UPDATE ops.public_visibility_state SET generation = generation + 1 WHERE singleton');
    await pool.query(`UPDATE ops.packet_visibility_materialization_state SET visibility_generation =
      (SELECT generation FROM ops.public_visibility_state WHERE singleton) WHERE singleton`);
    await pub.publish('meshcore:live', packet('revoked-observer'));
    await pub.publish('meshcore:live', packet('revoked-source', { rxNodeId: source, srcNodeId: 'BB'.repeat(32) }));
    await pub.publish('meshcore:live', packet('relay-collision', { rxNodeId: source, path: ['BBBB'], pathHashSizeBytes: 2 }));
    for (let i = 0; i < 100 && !seen.includes('relay-collision'); i++) await delay(25);
    assert.ok(seen.includes('relay-collision'), 'a relay prefix alone cannot identify a private endpoint');
    assert.equal(seen.some((hash) => hash.startsWith('revoked-')), false, 'privacy changes must fence queued/live data');
    const blocked = t.mock.method(analyticsPool, 'connect', async () => {
      throw new Error('Snapshot reads are unavailable');
    });
    const reconnectURL = new URL(socketURL);
    reconnectURL.searchParams.set('cursor', resumeCursor);
    reconnectURL.searchParams.set('packet_cursor', '1');
    reconnectURL.searchParams.set('initial_state', 'resume');
    try {
      for (const format of [undefined, INITIAL_STATE_COLUMNS_FORMAT]) {
        const url = new URL(reconnectURL);
        if (format) url.searchParams.set(INITIAL_STATE_FORMAT_PARAMETER, format);
        const resumed = new WebSocket(url);
        clients.push(resumed);
        const events: Array<Record<string, unknown>> = [];
        resumed.on('message', raw => {
          for (const line of raw.toString().split('\n')) events.push(JSON.parse(line));
        });
        for (let i = 0; i < 120 && !events.some(event => event.type === 'packet'); i++) await delay(25);
        const frames = events.filter(event => ['packet_resume', 'initial_state', 'packet'].includes(String(event.type)));
        assert.deepEqual(frames.map(event => event.type), ['packet_resume', 'packet']);
        assert.deepEqual(frames[0], { type: 'packet_resume', cursor: resumeCursor, ...(format ? { format } : {}) });
        assert.equal((frames[1]!.data as { packetHash: string }).packetHash, missed,
          'resume is exclusive and checks current privacy');
        resumed.terminate();
      }
      const invalid = new URL(reconnectURL);
      invalid.searchParams.set('cursor', (BigInt(resumeCursor) + 1_000_000n).toString());
      const outOfRange = new WebSocket(invalid);
      clients.push(outOfRange);
      const [code] = await once(outOfRange, 'close');
      assert.equal(code, 4009, 'out-of-range cursors still require a fresh snapshot');
      assert.equal(blocked.mock.callCount(), 0);
    } finally {
      blocked.mock.restore();
    }
    const transient = t.mock.method(analyticsPool, 'connect', async () => {
      throw new Error('Connection terminated due to connection timeout');
    }, { times: 1 });
    reconnectURL.searchParams.delete('initial_state');
    reconnectURL.searchParams.set(INITIAL_STATE_FORMAT_PARAMETER, INITIAL_STATE_COLUMNS_FORMAT);
    const resumed = new WebSocket(reconnectURL);
    clients.push(resumed);
    const replay: string[] = [];
    const snapshots: Array<[string, string]> = [];
    resumed.on('message', raw => {
      for (const line of raw.toString().split('\n')) {
        const msg = JSON.parse(line);
        if (msg.type === 'initial_state') snapshots.push([msg.format, msg.cursor]);
        if (msg.type === 'packet') replay.push(msg.data.packetHash);
      }
    });
    for (let i = 0; i < 120 && !replay.includes(missed); i++) await delay(25);
    assert.equal(transient.mock.callCount() >= 1, true);
    assert.deepEqual(snapshots, [[INITIAL_STATE_COLUMNS_FORMAT, resumeCursor]]);
    assert.deepEqual(replay, [missed], 'one same-socket recovery resumes exclusively under current privacy');
    resumed.terminate();
    const burst = Array.from({ length: 800 }, (_, i) => `burst-${i}`);
    await Promise.all(burst.map((hash) => pub.publish('meshcore:live', packet(hash, { rxNodeId: source }))));
    for (let attempt = 0; attempt < 200 && seen.filter((h) => h.startsWith('burst-')).length < 800; attempt++) await delay(10);
    assert.deepEqual(new Set(seen.filter((h) => h.startsWith('burst-'))), new Set(burst), 'a ready, bounded reader receives the full batch');
    // This DB is owned by the test. Missing authority suppresses broadcasts
    // and cached initial data, even though the cached epoch was once public.
    await pool.query('ALTER TABLE ops.public_visibility_state RENAME TO public_visibility_unavailable');
    await pub.publish('meshcore:live', packet('unavailable', { rxNodeId: source }));
    await delay(150);
    assert.equal(seen.includes('unavailable'), false);
    const cachedClient = new WebSocket(socketURL); clients.push(cachedClient);
    const [code] = await once(cachedClient, 'close');
    assert.equal(code, 1013, 'unavailable authority cannot reuse cached initial state');
  } finally {
    clients.forEach((client) => client.terminate());
    await closeWebSocketServer(wss);
    configureRamStore(null);
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await pub.quit(); await closeDb();
  }
});
