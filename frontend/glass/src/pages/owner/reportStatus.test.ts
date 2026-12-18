import assert from 'node:assert/strict';
import test from 'node:test';
import { reportStatus } from './reportStatus.js';

test('owner triage matches rounded last-seen alerts and never treats a missing or future report as fresh', () => {
  const now = Date.parse('2026-12-18T12:00:00Z');
  assert.equal(reportStatus('2026-12-18T11:30:31Z', now), 'recent');
  assert.equal(reportStatus('2026-12-18T11:30:30Z', now), 'overdue');
  assert.equal(reportStatus('2026-12-16T08:00:00Z', now), 'overdue');
  for (const value of [null, '', 'bad date', '2026-12-18T12:00:01Z']) assert.equal(reportStatus(value, now), 'unknown');
});
