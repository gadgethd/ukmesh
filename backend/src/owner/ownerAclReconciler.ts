import fs from 'node:fs';
import { query } from '../db/runtime.js';
import {
  getAppliedOwnerAclArtifact,
  getOwnerAclReadiness,
  getOwnerAuthorizationSnapshot,
  initOwnerAuthDb,
  saveOwnerAclArtifact,
  syncOperatorConfiguredOwnerGrants,
  updateOwnerAclState,
} from './ownerAuth.js';
import {
  readAclFile,
  reloadMosquitto,
  renderOwnerAcl,
  writeAclAtomically,
} from '../mqtt/aclManager.js';
import { allowedEmptyAclUsers, configuredPublicFeedReaders, ownerGrantConfigGeneration, parseOwnerGrantConfig, unmanagedAclUsers } from './ownerGrantConfig.js';
import { buildOwnerAclGrants } from './ownerAclGrants.js';
import { convergeOwnerAcl, createOwnerAclReadinessRecovery, createOwnerAclReconciliation } from './ownerAclConvergence.js';
import { createOwnerAclRuntime } from './ownerAclRuntime.js';
import { getPublicFeedConfig } from './publicFeedConfig.js';
import {
  getActivePublicFeedReaderUsernames,
} from './publicFeedRepository.js';

export type OwnerAclMode = 'shadow' | 'apply';

function ownerAclMode(): OwnerAclMode {
  const value = String(process.env['OWNER_ACL_MODE'] ?? 'apply').trim().toLowerCase();
  if (value !== 'shadow' && value !== 'apply') throw new Error(`INVALID_OWNER_ACL_MODE:${value}`);
  return value;
}

function systemReadwriteAclTopics(): string[] {
  return String(process.env['OWNER_ACL_SYSTEM_READWRITE_TOPICS'] ?? 'public/#')
    .split(',')
    .map((value) => value.trim())
    .filter(Boolean);
}

const reconciliation = createOwnerAclReconciliation(reconcileOwnerAuthorizationPass);
const runtime = createOwnerAclRuntime({
  initialize: initOwnerAuthDb,
  reconcile: reconcileOwnerAuthorization,
  refreshIntervalMs: () => {
    const interval = Number(process.env['OWNER_ACL_RECONCILE_INTERVAL_MS'] ?? 60_000);
    return Number.isFinite(interval) ? Math.max(10_000, Math.min(interval, 2_147_483_647)) : 60_000;
  },
  reportError: (error) => console.error('[owner-acl] reconciliation failed:', error instanceof Error ? error.message : String(error)),
});

const recoverReadiness = createOwnerAclReadinessRecovery({
  readState: getOwnerAclReadiness,
  reconcile: reconcileOwnerAuthorization,
  reportError: (error) => console.error('[owner-acl] readiness recovery failed:', error instanceof Error ? error.message : String(error)),
});

export function getConvergedOwnerAclReadiness(): ReturnType<typeof getOwnerAclReadiness> {
  return ownerAclMode() === 'apply' ? recoverReadiness() : getOwnerAclReadiness();
}

export function reconcileOwnerAuthorization(): Promise<void> {
  return reconciliation.reconcile();
}

function reconcileOwnerAuthorizationPass(): Promise<void> {
  return (async () => {
    const mode = ownerAclMode();
    const configured = parseOwnerGrantConfig(String(process.env['OWNER_MQTT_USERNAME_MAP'] ?? ''));
    const configGeneration = ownerGrantConfigGeneration(configured);
    await syncOperatorConfiguredOwnerGrants(configured, configGeneration);

    const snapshot = await getOwnerAuthorizationSnapshot('password');
    const publicFeedConfig = getPublicFeedConfig();
    const publicFeedReaders = publicFeedConfig.configured
      ? await getActivePublicFeedReaderUsernames(query)
      : new Set<string>();
    const explicitPublicFeedReaders = configuredPublicFeedReaders();
    const grants = buildOwnerAclGrants(
      snapshot,
      publicFeedReaders,
      explicitPublicFeedReaders,
      allowedEmptyAclUsers(),
    );
    const currentContent = readAclFile();
    const rendered = renderOwnerAcl(
      currentContent,
      grants,
      unmanagedAclUsers(),
      [...allowedEmptyAclUsers(), ...explicitPublicFeedReaders],
      [String(process.env['MQTT_USERNAME'] ?? 'backend').trim() || 'backend'],
      systemReadwriteAclTopics(),
    );
    const outcome = await convergeOwnerAcl({
      mode, currentContent, rendered,
      allowEmptyCutover: String(process.env['OWNER_ACL_ALLOW_EMPTY_CUTOVER'] ?? '') === '1',
    }, {
      readState: getOwnerAclReadiness,
      loadAppliedArtifact: getAppliedOwnerAclArtifact,
      updateState: updateOwnerAclState,
      saveArtifact: saveOwnerAclArtifact,
      readAcl: readAclFile,
      writeAcl: writeAclAtomically,
      writeShadow: (content) => fs.writeFileSync(
        process.env['OWNER_ACL_SHADOW_PATH'] ?? '/tmp/meshcore-owner-acl.shadow',
        content, { encoding: 'utf8', mode: 0o600 },
      ),
      reload: reloadMosquitto,
    });
    console.log('[owner-acl] convergence', { generation: rendered.generation, outcome });
  })().catch(async (error: unknown) => {
    const message = error instanceof Error ? error.message : String(error);
    await updateOwnerAclState({ lastError: message }).catch(() => undefined);
    throw error;
  });
}

export function startOwnerAuthorizationReconciler(): void {
  runtime.start();
}

export function ownerAuthorizationAvailable(): boolean {
  return runtime.isAvailable();
}

export async function stopOwnerAuthorizationReconciler(): Promise<void> {
  await runtime.stop();
  await reconciliation.waitForIdle();
}
