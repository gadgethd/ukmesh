import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import {
  actOnObserverRegistration,
  listObserverRegistrations,
  operatorActor,
  validateDecisionReason,
  validateIdempotencyKey,
} from './operatorOperations.js';

test('operator mutation inputs are bounded and canonical', () => {
  assert.equal(validateIdempotencyKey('request-key-1234567890'), 'request-key-1234567890');
  assert.throws(() => validateIdempotencyKey('short'), /INVALID_IDEMPOTENCY_KEY/);
  assert.throws(
    () => validateIdempotencyKey('request key with spaces'),
    /INVALID_IDEMPOTENCY_KEY/,
  );
  assert.equal(validateDecisionReason(' Reviewed and approved '), 'Reviewed and approved');
  assert.throws(() => validateDecisionReason('no'), /INVALID_DECISION_REASON/);
});

test('browser audit actors are stable, pseudonymous, and distinct from automation', () => {
  const first = operatorActor('session', 'secret-session-token');
  const again = operatorActor('session', 'secret-session-token');
  assert.deepEqual(first, again);
  assert.doesNotMatch(first.id, /secret-session-token/);
  assert.notEqual(first.id, operatorActor('session', 'other-session-token').id);
  assert.deepEqual(operatorActor('automation'), {
    id: 'automation-token',
    mode: 'automation',
  });
});

test('observer registration operator SQL targets the core schema', async () => {
  const statements: string[] = [];
  const record = async (text: string) => {
    statements.push(text);
    return { rows: [] };
  };
  const query = record as unknown as Parameters<typeof listObserverRegistrations>[0];

  await listObserverRegistrations(query, 'pending', 10);
  assert.match(statements[0] ?? '', /FROM core\.observer_registration_requests duplicate/);
  assert.match(statements[0] ?? '', /FROM core\.observer_registration_requests request/);
  assert.doesNotMatch(statements[0] ?? '', /FROM observer_registration_requests /);

  await assert.rejects(() => actOnObserverRegistration(query, {
    requestId: '13',
    action: 'approve',
    reason: 'Registration reviewed',
    idempotencyKey: 'operator-test-key-0001',
    actor: operatorActor('automation'),
  }), /AUDIT_WRITE_FAILED/);
  assert.match(statements[1] ?? '', /UPDATE core\.observer_registration_requests request/);
  assert.match(statements[1] ?? '', /INSERT INTO core\.observers /);
  assert.doesNotMatch(statements[1] ?? '', /UPDATE observer_registration_requests /);
});

test('operator operations dashboard does not query the retired ML learner state', () => {
  const source = readFileSync(new URL('./operatorOperations.ts', import.meta.url), 'utf8');
  assert.doesNotMatch(source, /\bml_learner_state\b/);
});
