import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { SoakPublication, soakInvocationToken, writeSoakSocketProgress } from './soakPublication.js';

test('standalone calls retain compatibility while supplied invocation identities stay exact',()=>{
  const token='a'.repeat(32);assert.equal(soakInvocationToken(token),token);
  const generated=soakInvocationToken(undefined);assert.match(generated,/^[a-f0-9-]{36}$/);
  assert.notEqual(soakInvocationToken(undefined),generated);
  assert.throws(()=>soakInvocationToken('invalid'),/UUID/);
});

test('a known failure before either publisher retains a conservative zero-publication receipt',()=>{
  const phase=new SoakPublication();phase.stage='baseline-counts';
  const receipt=phase.failure({guardCompleted:true,invocationToken:'owned',countsScope:{sha256:'owned-workset'}},
    Object.assign(new Error('counter timed out'),{code:'57014'}));
  assert.equal(receipt.passed,false);assert.equal(receipt.phase,'pre-publication');
  assert.equal(receipt.publicationStarted,false);assert.equal(receipt.ackPublished,0);
  assert.equal(receipt.auxiliaryPublished,0);assert.equal(receipt.error.code,'57014');
  assert.equal(receipt.stage,'baseline-counts');
});

test('entering either publisher latches before any send or synchronous rejection and cannot attest zero publication',()=>{
  for(const publisher of ['ACK','auxiliary']){
    const phase=new SoakPublication();
    phase.begin();
    const failure=new Error(publisher+' publisher failed before ACK receipt');
    const receipt=phase.failure({publicationStarted:false,phase:'pre-publication'},failure);
    assert.equal(receipt.publicationStarted,true);assert.equal(receipt.phase,'publication');
    assert.equal(receipt.ackPublished,null);assert.equal(receipt.auxiliaryPublished,null);
    phase.ackPublished=0;phase.auxiliaryPublished=0;
    assert.equal(phase.failure({},failure).publicationStarted,true,'zero acknowledgements do not prove no sends');
  }
});

test('later SQL failure preserves completed publication, delivery and drain without inventing reconciliation',()=>{
  const phase = new SoakPublication();
  phase.begin();
  phase.ackPublished = 72000;
  phase.auxiliaryPublished = 240;
  const context = { invocationToken: 'a'.repeat(32), countsScope: { sha256: 'owned-workset' } };
  phase.complete('publication', { ...context, passed: true, acknowledgedMs: 2400100 });
  phase.complete('delivery', { ...context, passed: true, wsPackets: 72000, elapsedMs: 2400200 });
  phase.complete('drain', { ...context, passed: true, drainElapsedMs: 4500 });
  phase.stage = 'final-verification';
  const receipt = phase.failure(context, new Error('parent-key query timed out'));
  assert.equal(receipt.passed, false);
  assert.equal(receipt.stage, 'final-verification');
  assert.equal(receipt.completedPhases.publication?.acknowledgedMs, 2400100);
  assert.equal(receipt.completedPhases.delivery?.wsPackets, 72000);
  assert.equal(receipt.completedPhases.drain?.drainElapsedMs, 4500);
  assert.equal(receipt.completedPhases.reconciliation, undefined);
  assert.throws(() => phase.complete('drain', { passed: true }), /already recorded/);
});

test('an interrupted socket rehearsal retains the latest confirmed counts without a final delivery verdict', async t => {
  const dir = await mkdtemp(path.join(tmpdir(), 'socket-progress-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const token = soakInvocationToken(undefined);
  const socket = { format: 'legacy', received: 1998, duplicates: 0, outOfOrder: 0, errors: 0,
    unexpectedCloses: 0, auxiliaryReceived: 3, auxiliaryDuplicates: 0,
    missing: 52002, passed: false, cursor: 'private-fixture-value' };
  writeSoakSocketProgress(dir, token, 54000, 2000, 0, [socket]);
  const file = path.join(dir, 'socket-progress.json');
  const read = async () => JSON.parse(await readFile(file, 'utf8'));
  assert.equal((await read()).acknowledged, 2000);
  assert.equal((await read()).http, undefined);
  const failedRead = { name: 'history', burstOrdinal: 4, ms: 123, status: 503,
    failureKind: 'private upstream message', url: '/private-request-url' };
  writeSoakSocketProgress(dir, token, 54000, 3999, 1, [{ ...socket, received: 3997 }], {
    scheduled: 3840, attempted: 8, reads: [failedRead],
  });
  const latest = await read();
  assert.equal(latest.invocationToken, token);
  assert.equal(latest.phase, 'publication-progress');
  assert.deepEqual(latest.http, {
    demand: { scheduled: 3840, attempted: 8, completed: 1 },
    latency: [{ name: 'history', requests: 1, failures: 1,
      firstFailure: { burstOrdinal: 4, status: 503, kind: 'other' },
      p50Ms: 123, p95Ms: 123, p99Ms: 123 }],
  });
  assert.doesNotMatch(JSON.stringify(latest), /private/);
  assert.equal(latest.acknowledged, 3999);
  assert.equal(latest.publishErrors, 1);
  assert.equal(latest.planned, 54000);
  assert.ok(!('passed' in latest));
  assert.deepEqual(latest.sockets, [{ format: 'legacy', received: 3997, duplicates: 0, outOfOrder: 0,
    errors: 0, unexpectedCloses: 0, auxiliaryReceived: 3, auxiliaryDuplicates: 0 }]);
  assert.equal((await stat(file)).mode & 0o777, 0o600);
  assert.deepEqual(await readdir(dir), ['socket-progress.json']);
});
