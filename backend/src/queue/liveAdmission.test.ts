import assert from 'node:assert/strict';
import test from 'node:test';
import { linkLiveAdmissionRefusals } from '../metrics/queue.js';
import { reportLiveLinkAdmission } from './publisher.js';

test('live link refusals keep exact counts and rate-limit identifier-free warnings', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-01-01T00:00:00Z') });
  const warning = t.mock.method(console, 'warn', () => {});
  linkLiveAdmissionRefusals.reset();
  reportLiveLinkAdmission(null);
  reportLiveLinkAdmission({ status: 'accepted', jobId: 'internal job' });
  for (let i = 0; i < 10; i++) reportLiveLinkAdmission({ status: 'full', jobId: null });
  reportLiveLinkAdmission({ status: 'worker_unavailable', jobId: null });
  assert.equal(warning.mock.callCount(), 2);
  t.mock.timers.tick(60_000);
  reportLiveLinkAdmission({ status: 'full', jobId: null });
  assert.equal(warning.mock.callCount(), 3);
  assert.deepEqual(warning.mock.calls[0]?.arguments, ['[link-queue] live observation not admitted', 'full']);
  const counts = (await linkLiveAdmissionRefusals.get()).values.map(({ labels, value }) => [labels['status'], value]);
  assert.deepEqual(counts, [['full', 11], ['worker_unavailable', 1]]);
});
