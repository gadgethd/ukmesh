import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import type WebSocket from 'ws';
import { WebSocketServer } from 'ws';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { SoakPacketReceipts, auxiliaryObservationIndex, auxiliarySocketObservations, indexReplayHashes, readReplayInput, resumingPublicSocket, soakSocketUrl, socketCloseDetails, waitForInitialState } from './soakSocket.js';
import { SoakPublication } from './soakPublication.js';

const receiver='0102'+'11'.repeat(30);
const date='2026-11-14T00:00:00.000Z';
const next='2026-11-14T00:00:01.000Z';
const topic=`meshcore/LHR/${receiver}/packets`;
const packetColumns='time,packet_hash,rx_node_id,network,topic';
const rawColumns='time,packet_hash,rx_node_id,raw_hex';
function writeInput(directory: string, packets: string[], raw: string[], headers = packetColumns) {
  return Promise.all([
    writeFile(path.join(directory,'packets.csv.gz'), gzipSync([headers,...packets].join('\n')+'\n')),
    writeFile(path.join(directory,'raw_packets.csv.gz'), gzipSync([rawColumns,...raw].join('\n')+'\n')),
  ]);
}

test('full-stack input validates paired ACK rows and preserves their identities and scope',async t=>{
  const directory=await mkdtemp(path.join(os.tmpdir(),'ukmesh-soak-socket-'));
  t.after(()=>rm(directory,{recursive:true,force:true}));
  const caseReceiver='AB'.repeat(32);
  const packets=[`${date},a,${caseReceiver},ukmesh,${topic}`,`${next},b,${caseReceiver.toLowerCase()},ukmesh,${topic}`];
  const raw=[`${date},a,${caseReceiver},000A`,`${next},b,${caseReceiver.toLowerCase()},000B`];
  await writeInput(directory,packets,raw);
  const { hashes, expected, socketScope }=await readReplayInput(directory,2,true);
  assert.deepEqual(hashes,['a','b']);
  assert.deepEqual([...expected], hashes.map((hash, i) => [hash, i]));
  assert.deepEqual(socketScope,{network:'ukmesh',observer:caseReceiver.toLowerCase(),ackRows:2});
  const socket=soakSocketUrl(new URL('http://127.0.0.1:3100/'),socketScope);
  assert.equal(socket.href,'ws://127.0.0.1:3100/ws?network=ukmesh&observer='+caseReceiver.toLowerCase());
  await assert.rejects(readReplayInput(directory,3,true),/every requested row/);
  await assert.rejects(readReplayInput(directory,1,true),/exactly the requested rows/);
  await writeInput(directory,packets,[...raw].reverse());
  await assert.rejects(readReplayInput(directory,2,true),/unmatched or unordered/);
  await writeInput(directory,[...packets].reverse(),[...raw].reverse());
  await assert.rejects(readReplayInput(directory,2,true),/unmatched or unordered/);
});

test('invalid scope, duplicate input columns and duplicate hashes refuse publication',async t=>{
  const directory=await mkdtemp(path.join(os.tmpdir(),'ukmesh-soak-socket-'));
  t.after(()=>rm(directory,{recursive:true,force:true}));
  const first=`${date},a,${receiver},ukmesh,${topic}`;
  const firstRaw=`${date},a,${receiver},000A`;
  for(const [lastReceiver,network,error] of [
    ['', 'ukmesh', /valid receiver/], ['z'.repeat(64), 'ukmesh', /valid receiver/],
    ['22'.repeat(32), 'ukmesh', /same receiver/], [receiver, 'test', /ukmesh on every row/],
  ] as const){
    await writeInput(directory,[first,`${next},b,${lastReceiver},${network},${topic}`],
      [firstRaw,`${next},b,${lastReceiver},000B`]);
    await assert.rejects(readReplayInput(directory,2,true),error);
  }
  await writeInput(directory,[first,`${next},a,${receiver},ukmesh,${topic}`],[firstRaw,`${next},a,${receiver},000B`]);
  await assert.rejects(readReplayInput(directory,2,true),/distinct hashes/);
  await writeInput(directory,[first],[firstRaw],packetColumns+',rx_node_id');
  await assert.rejects(readReplayInput(directory,1,true),/unique input columns/);
});

test('standalone calls preserve their existing unscoped network subscription',async t=>{
  const directory=await mkdtemp(path.join(os.tmpdir(),'ukmesh-soak-socket-'));
  t.after(()=>rm(directory,{recursive:true,force:true}));
  await writeInput(directory,['a'],[],'packet_hash');
  const { socketScope }=await readReplayInput(directory,1,false);
  assert.deepEqual(socketScope,{network:'ukmesh',observer:null,ackRows:1});
  assert.equal(soakSocketUrl(new URL('http://127.0.0.1:3101/anything'),socketScope).href,'ws://127.0.0.1:3101/ws?network=ukmesh');
});

test('open alone cannot start replay; real initial_state completes readiness and releases listeners', async () => {
  const events = new EventEmitter();
  let ready = false;
  const waiting = waitForInitialState(events as unknown as WebSocket).then(() => { ready = true; });
  events.emit('open'); await Promise.resolve(); assert.equal(ready, false);
  events.emit('message', Buffer.from('{"type":"packet"}')); await Promise.resolve(); assert.equal(ready, false);
  events.emit('message', Buffer.from('{"type":"initial_state","data":{}}'));
  await waiting;
  assert.equal(events.listenerCount('message'), 0); assert.equal(events.listenerCount('close'), 0);
});

test('closed, failed or malformed subscriptions fail before publishing', async () => {
  for (const event of ['close', 'error', 'malformed']) {
    const events = new EventEmitter();
    const waiting = waitForInitialState(events as unknown as WebSocket);
    if (event === 'malformed') events.emit('message', Buffer.from('{broken'));
    else events.emit(event, new Error('lost subscription'));
    await assert.rejects(waiting);
    assert.equal(events.listenerCount('message'), 0);
  }
});

test('a silent subscription has a bounded readiness deadline', async () => {
  const events = new EventEmitter();
  await assert.rejects(waitForInitialState(events as unknown as WebSocket, 5), /initial state deadline/);
  assert.equal(events.listenerCount('message'), 0);
});

test('the actual pre-initial wire close code and bounded reason survive the failed-publication receipt',async()=>{
  const events=new EventEmitter();
  const waiting=waitForInitialState(events as unknown as WebSocket);
  const reason='initial state is temporarily unavailable';
  events.emit('close',1013,Buffer.from(reason));
  await assert.rejects(waiting,error=>{
    assert.match((error as Error).message,/code 1013/);
    const receipt=new SoakPublication().failure({socketScope:{network:'ukmesh',observer:receiver,ackRows:72000}},error);
    assert.deepEqual(receipt.error.webSocketClose,{code:1013,reason});
    assert.equal(receipt.publicationStarted,false);assert.equal(receipt.ackPublished,0);
    return true;
  });
  assert.equal(events.listenerCount('close'),0);
  assert.deepEqual(socketCloseDetails(undefined,undefined),{code:null,reason:''},'absent wire codes are never invented');
  assert.deepEqual(socketCloseDetails(1006,Buffer.from('x'.repeat(512))),{code:1006,reason:'x'.repeat(256)});
});

test('counts duplicate cohort packets both within and across batched socket writes', () => {
  const receipts = new SoakPacketReceipts(indexReplayHashes(['first', 'second']));
  const packet = (packetHash: string) => JSON.stringify({ type: 'packet', data: { packetHash } });
  receipts.receive(Buffer.from([packet('first'), packet('first'), packet('auxiliary')].join('\n')));
  receipts.receive(Buffer.from([packet('second'), packet('first')].join('\n')));
  assert.equal(receipts.size, 2);
  assert.ok(receipts.has('first') && receipts.has('second'));
  assert.equal(receipts.has('auxiliary'), false);
  assert.equal(receipts.duplicates, 2);
});

test('first observations preserve fixture order across frames and duplicate replays', () => {
  const receipts = new SoakPacketReceipts(indexReplayHashes(['a','b','c']));
  for (const hash of ['a','a','c','b']) {
    receipts.receive(Buffer.from(JSON.stringify({type:'packet',data:{packetHash:hash}})));
  }
  assert.equal(receipts.duplicates, 1);
  assert.equal(receipts.outOfOrder, 2);
});


test('public qualification reconnects at the last processed line in each negotiated format', async t => {
  for (const format of ['legacy', 'columns-v1'] as const) {
    await t.test(format, async () => {
      const server = new WebSocketServer({port: 0, host: '127.0.0.1'});
      await once(server, 'listening');
      const address = server.address();
      assert.ok(address && typeof address !== 'string');
      const starts: Array<string | null> = [];
      const hashes = ['one', 'two', 'three', 'four', 'five'];
      const auxiliary = auxiliarySocketObservations({ukmeshHashes: ['channel'], channelHashes: ['channel'], observerIds: ['AA', 'BB']});
      const client = resumingPublicSocket(new URL('http://127.0.0.1:' + address.port), indexReplayHashes(hashes), format, 2, auxiliary, undefined, 10);
      server.on('connection', (ws, request) => {
        const q = new URL(request.url!, 'http://localhost').searchParams;
        starts.push(q.get('cursor'));
        assert.equal(q.get('observer'), null);
        assert.equal(q.get('initial_state_format') ?? 'legacy', format);
        assert.equal(q.get('initial_state'), q.has('cursor') ? 'resume' : null);
        const start = Number(q.get('cursor') ?? 0);
        ws.send(JSON.stringify({type: q.has('cursor') ? 'packet_resume' : 'initial_state', cursor: String(start),
          ...(format === 'legacy' ? {} : {format})}));
        const events = [...[...hashes].map(hash => ({packetHash: hash})),
          {packetHash: 'channel', rxNodeId: 'AA'}, {packetHash: 'channel', rxNodeId: 'BB'}];
        ws.send(events.slice(start).map((data, i) => JSON.stringify({
          type: 'packet', cursor: String(start + i + 1), data,
        })).join('\n'));
      });
      try {
        await client.connect();
        const end = Date.now() + 5_000;
        while (Date.now() < end && !client.complete) await delay(10);
        assert.deepEqual(starts, [null, '2']);
        assert.deepEqual(client.snapshot(), {format, received: 5, missing: 0, duplicates: 0,
          outOfOrder: 0, auxiliaryExpected: 2, auxiliaryReceived: 2, auxiliaryDuplicates: 0, snapshots: 1, resumes: 1, interrupted: true, errors: 0, unexpectedCloses: 0, passed: true});
      } finally {
        client.stop();
        await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
      }
    });
  }
});

test('the shared identity index is immutable and resolves exact hashes across bitset byte boundaries', () => {
  const hashes = Array.from({length: 19}, (_, i) => (18 - i).toString(16).padStart(64, '0'));
  const original = [...hashes];
  const index = indexReplayHashes(hashes);
  hashes.reverse();
  assert.deepEqual([...index], original.map((hash, i) => [hash, i]));
  assert.equal(index.get(original[0]!.toUpperCase() + '0'), undefined);
  const a = new SoakPacketReceipts(index), b = new SoakPacketReceipts(index);
  for (const hash of original) b.receiveHash(hash);
  for (const i of [0, 7, 8, 15, 16, 18, 8, 16]) a.receiveHash(original[i]);
  assert.equal(a.size, 6);
  assert.equal(a.duplicates, 2);
  assert.equal(a.has(original[9]!), false);
  assert.deepEqual([b.size, b.duplicates, b.outOfOrder], [19, 0, 0]);
});

test('receipt faults after reconnect fail only the affected public client', async t => {
  const shared = indexReplayHashes(['one', 'two', 'three', 'four']);
  const auxiliary = auxiliaryObservationIndex(auxiliarySocketObservations({
    ukmeshHashes: ['channel'], channelHashes: ['channel'], observerIds: ['AA', 'BB'],
  }));
  const formats = ['legacy', 'columns-v1'] as const;
  for (const badFormat of formats) {
    for (const fault of ['loss', 'duplicate', 'reorder', 'aux-loss', 'aux-repeat', 'wrong-receiver', 'resume-cursor'] as const) {
      await t.test(badFormat + ' ' + fault, {timeout: 10_000}, async () => {
        const server = new WebSocketServer({port: 0, host: '127.0.0.1'});
        await once(server, 'listening');
        const address = server.address();
        assert.ok(address && typeof address !== 'string');
        const clients = formats.map(format => resumingPublicSocket(new URL('http://127.0.0.1:' + address.port),
          shared, format, 1, auxiliary, undefined, 1));
        const completed = new Set<string>();
        server.on('connection', (ws, request) => {
          const q = new URL(request.url!, 'http://localhost').searchParams;
          const format = q.get('initial_state_format') ?? 'legacy';
          const resume = q.get('cursor');
          const broken = badFormat === format;
          ws.send(JSON.stringify({type: resume === null ? 'initial_state' : 'packet_resume',
            cursor: broken && fault === 'resume-cursor' ? '0' : resume ?? '0',
            ...(format === 'legacy' ? {} : {format})}));
          if (resume === null) {
            ws.send(JSON.stringify({type: 'packet', cursor: '1', data: {packetHash: 'one'}}));
            return;
          }
          assert.equal(resume, '1');
          const events = ['two', 'three', 'four'].map(packetHash => ({packetHash, rxNodeId: 'aa'}));
          events.push({packetHash: 'channel', rxNodeId: 'aa'}, {packetHash: 'channel', rxNodeId: 'bb'});
          if (broken) {
            if (fault === 'loss') events.splice(1, 1);
            if (fault === 'duplicate') events.unshift({packetHash: 'one', rxNodeId: 'aa'});
            if (fault === 'reorder') [events[0], events[1]] = [events[1]!, events[0]!];
            if (fault === 'aux-loss') events.pop();
            if (fault === 'aux-repeat') events.push(events.at(-1)!);
            if (fault === 'wrong-receiver') events.at(-1)!.rxNodeId = 'cc';
          }
          ws.send(events.map((data, i) => JSON.stringify({type: 'packet', cursor: String(i + 2), data})).join('\n'));
          ws.once('pong', () => completed.add(format));
          ws.ping();
        });
        try {
          await Promise.all(clients.map(client => client.connect()));
          const deadline = Date.now() + 5000;
          while (completed.size !== 2 && Date.now() < deadline) await delay(5);
          assert.equal(completed.size, 2);
          for (const client of clients) {
            const row = client.snapshot();
            assert.equal(row.snapshots, 1);
            assert.equal(row.resumes, row.format === badFormat && fault === 'resume-cursor' ? 0 : 1);
            assert.equal(row.interrupted, true);
            assert.equal(row.passed, row.format !== badFormat);
            if (row.format !== badFormat) continue;
            if (fault === 'loss') assert.equal(row.missing, 1);
            if (fault === 'duplicate') assert.equal(row.duplicates, 1);
            if (fault === 'reorder') assert.equal(row.outOfOrder, 2);
            if (fault === 'aux-loss') assert.equal(row.auxiliaryReceived, 1);
            if (fault === 'aux-repeat') assert.equal(row.auxiliaryDuplicates, 1);
            if (fault === 'wrong-receiver') assert.equal(row.errors, 1);
            if (fault === 'resume-cursor') assert.ok(row.errors > 0);
          }
        } finally {
          for (const client of clients) client.stop();
          await new Promise<void>(resolve => server.close(() => resolve()));
        }
      });
    }
  }
});
