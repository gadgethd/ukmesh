import assert from 'node:assert/strict';
import test from 'node:test';
import { generateKeyPairSync, sign } from 'node:crypto';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { restoreReceiptKeyFingerprint } from '../backup/receipt.js';
import {
  assertDataLifecycleGate,
  compressionPolicy,
  configuredCompressionTargets,
  configuredLifecycleTargets,
  dataLifecycleConfigurationStatus,
  lifecyclePolicy,
} from './dataLifecycle.js';

function receiptEnvironment(restoreVerifiedAt = '2026-07-28T12:00:00.000Z') {
  const root = mkdtempSync(path.join(os.tmpdir(), 'meshcore-lifecycle-receipt-'));
  // The verify key is a separately provisioned secret; it is never published
  // alongside the receipt it verifies.
  const receiptDirectory = path.join(root, 'receipts');
  const keyDirectory = path.join(root, 'trusted-keys');
  mkdirSync(receiptDirectory);
  mkdirSync(keyDirectory);
  const pair = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const receiptPath = path.join(receiptDirectory, 'receipt.json');
  const verifyKeyPath = path.join(keyDirectory, 'verify.pem');
  const payload = {
    format: 'meshcore-restore-receipt-v1',
    receipt_id: 'restore-20260728T120000Z',
    backup_id: 'backup-20260728T100000Z',
    backup_completed_at: '2026-07-28T10:30:00.000Z',
    restore_started_at: '2026-07-28T11:00:00.000Z',
    restore_verified_at: restoreVerifiedAt,
    restore_duration_seconds: 3600,
    archive_sha256: 'a'.repeat(64),
    source_revision: 'b'.repeat(40),
    schema_version: 29,
    datasets: ['analytics', 'owner_auth', 'mosquitto', 'redis', 'configuration'],
    checks: {
      migrations: 'passed',
      integrity: 'passed',
      owner_lookup: 'passed',
      readiness: 'passed',
    },
    status: 'verified',
  };
  const bytes = Buffer.from(`${JSON.stringify(payload)}\n`);
  writeFileSync(receiptPath, bytes);
  writeFileSync(`${receiptPath}.sig`, sign('sha256', bytes, pair.privateKey));
  writeFileSync(verifyKeyPath, pair.publicKey.export({ type: 'spki', format: 'pem' }));
  const publicKey = pair.publicKey.export({ type: 'spki', format: 'pem' });
  return {
    DATA_LIFECYCLE_RESTORE_RECEIPT_PATH: receiptPath,
    DATA_LIFECYCLE_RECEIPT_VERIFY_KEY_PATH: verifyKeyPath,
    DATA_LIFECYCLE_RECEIPT_VERIFY_KEY_SHA256: restoreReceiptKeyFingerprint(publicKey),
  };
}

test('data lifecycle targets are closed and destructive gates fail closed', () => {
  assert.equal(lifecyclePolicy('packets').retention, '30 days');
  assert.equal(lifecyclePolicy('owner_packet_share_deliveries').retention, '30 days');
  assert.equal(lifecyclePolicy('node_neighbor_samples').retention, '7 days');
  assert.equal(compressionPolicy('packets').compressAfter, '3 days');
  assert.equal(compressionPolicy('packet_paths').compressAfter, '7 days');
  assert.equal(compressionPolicy('node_status_samples').compressAfter, '3 days');
  assert.equal(compressionPolicy('node_neighbor_samples').compressAfter, '1 day');
  assert.throws(() => lifecyclePolicy('packet_paths'), /unsupported data lifecycle target/);
  assert.throws(() => lifecyclePolicy('made_up'), /unsupported/);
  assert.throws(() => configuredLifecycleTargets('packets,made_up'), /unsupported/);
  assert.throws(() => configuredCompressionTargets('packets,made_up'), /unsupported/);

  const now = new Date('2026-07-29T12:00:00.000Z');
  const validEnv = {
    DATA_LIFECYCLE_RETENTION_ENABLED: 'true',
    DATA_LIFECYCLE_COMPRESSION_ENABLED: 'true',
    DATA_LIFECYCLE_RETENTION_TARGETS: 'packets,node_status_samples,node_neighbor_samples',
    DATA_LIFECYCLE_COMPRESSION_TARGETS:
      'packets,packet_paths,node_status_samples,node_neighbor_samples',
    ...receiptEnvironment(),
  };
  assert.equal(assertDataLifecycleGate({
    action: 'retention',
    target: 'packets',
    approval: 'apply-data-lifecycle-retention-packets',
    env: validEnv,
    now,
  }).table, 'packets');
  assert.throws(() => assertDataLifecycleGate({
    action: 'retention',
    target: 'packets',
    approval: 'wrong',
    env: validEnv,
    now,
  }), /--approve/);
  assert.throws(() => assertDataLifecycleGate({
    action: 'retention',
    target: 'packets',
    approval: 'apply-data-lifecycle-retention-packets',
    env: validEnv,
    now: new Date('2026-08-10T12:00:00.000Z'),
  }), /last 7 days/);
  assert.throws(() => assertDataLifecycleGate({
    action: 'compression',
    target: 'frontend_error_events',
    approval: 'apply-data-lifecycle-compression-frontend_error_events',
    env: {
      ...validEnv,
      DATA_LIFECYCLE_COMPRESSION_TARGETS: 'frontend_error_events',
    },
    now,
  }), /unsupported compression target/);
  assert.throws(() => assertDataLifecycleGate({
    action: 'retention',
    target: 'packets',
    approval: 'apply-data-lifecycle-retention-packets',
    env: {
      ...validEnv,
      DATA_LIFECYCLE_RETENTION_TARGETS: 'packets',
    },
    now,
  }), /must include required core targets/);
  assert.equal(assertDataLifecycleGate({
    action: 'compression',
    target: 'packet_paths',
    approval: 'apply-data-lifecycle-compression-packet_paths',
    env: validEnv,
    now,
  }).table, 'packet_paths');
  for (const operation of ['resume','pause'] as const) {
    const parameters = {action:'compression', target:'packet_paths', operation, env:validEnv, now} as const;
    const approval = `${operation}-data-lifecycle-compression-packet_paths`;
    assert.equal(assertDataLifecycleGate({...parameters, approval}).table, 'packet_paths');
    assert.throws(() => assertDataLifecycleGate({...parameters,
      approval:'apply-data-lifecycle-compression-packet_paths'}), /approval|approve/);
    assert.throws(() => assertDataLifecycleGate({...parameters, approval, env:{...validEnv,
      DATA_LIFECYCLE_RESTORE_RECEIPT_PATH:undefined}}), /RECEIPT_PATH/);
    assert.throws(() => assertDataLifecycleGate({...parameters, action:'retention', target:'packets',
      approval:`${operation}-data-lifecycle-retention-packets`}), /limited to compression/);
  }
});

test('enabled high-volume lifecycle work requires every reviewed core target', () => {
  const incomplete = dataLifecycleConfigurationStatus({
    DATA_LIFECYCLE_RETENTION_ENABLED: 'true',
    DATA_LIFECYCLE_RETENTION_TARGETS: 'packets',
    DATA_LIFECYCLE_COMPRESSION_ENABLED: 'true',
    DATA_LIFECYCLE_COMPRESSION_TARGETS: 'packets,packet_paths',
  });
  assert.equal(incomplete.ready, false);
  assert.deepEqual(incomplete.missingRetentionTargets, [
    'node_status_samples',
    'node_neighbor_samples',
  ]);
  assert.deepEqual(incomplete.missingCompressionTargets, [
    'node_status_samples',
    'node_neighbor_samples',
  ]);

  const complete = dataLifecycleConfigurationStatus({
    DATA_LIFECYCLE_RETENTION_ENABLED: 'true',
    DATA_LIFECYCLE_RETENTION_TARGETS: 'packets,node_status_samples,node_neighbor_samples',
    DATA_LIFECYCLE_COMPRESSION_ENABLED: 'true',
    DATA_LIFECYCLE_COMPRESSION_TARGETS:
      'packets,packet_paths,node_status_samples,node_neighbor_samples',
  });
  assert.equal(complete.ready, true);
  assert.deepEqual(complete.missingRetentionTargets, []);
  assert.deepEqual(complete.missingCompressionTargets, []);

  assert.equal(dataLifecycleConfigurationStatus({}).ready, true);
});
