import assert from 'node:assert/strict';
import { test } from 'node:test';
import { evaluateParityHours } from './statsParityAudit.js';

const hours = (values: Record<string, number>) => new Map(Object.entries(values));

test('parity accepts a within-tolerance hourly difference', () => {
  const report = evaluateParityHours(hours({ '2026-12-01T10': 1000 }), hours({ '2026-12-01T10': 1004 }));
  assert.equal(report.mismatched, 0);
  assert.equal(report.hours[0]?.difference, 4);
});

test('parity always allows five packets on small hours', () => {
  const report = evaluateParityHours(hours({ '2026-12-01T10': 30 }), hours({ '2026-12-01T10': 35 }));
  assert.equal(report.mismatched, 0);
  assert.equal(report.hours[0]?.tolerance, 5);
});

test('parity flags a privacy-sized over-count', () => {
  // The failure mode that matters: the rollup counts every packet while the raw
  // chart query filters private ones, so a 40 % gap must not pass.
  const report = evaluateParityHours(hours({ '2026-12-01T16': 10253 }), hours({ '2026-12-01T16': 6650 }));
  assert.equal(report.mismatched, 1);
  assert.equal(report.hours[0]?.ok, false);
});

test('parity reports an hour that exists on only one side', () => {
  const report = evaluateParityHours(
    hours({ '2026-12-01T10': 500, '2026-12-01T11': 700 }),
    hours({ '2026-12-01T10': 500 }),
  );
  assert.equal(report.mismatched, 1);
  assert.equal(report.hours.find((row) => row.hour === '2026-12-01T11')?.legacy, 0);
});
