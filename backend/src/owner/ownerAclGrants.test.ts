import assert from 'node:assert/strict';
import test from 'node:test';
import { renderOwnerAcl } from '../mqtt/aclManager.js';
import { buildOwnerAclGrants } from './ownerAclGrants.js';

const NODE_ID = 'A1'.repeat(32);
const BASE = 'user backend\ntopic readwrite public/#\n';

test('inactive and zero-node accounts are dropped from managed grants', () => {
  const grants = buildOwnerAclGrants([
    { mqttUsername: 'revoked', isActive: false, nodeIds: [NODE_ID] },
    { mqttUsername: 'empty', isActive: true, nodeIds: [] },
    { mqttUsername: 'active', isActive: true, nodeIds: [NODE_ID] },
  ], new Set(), [], []);
  assert.deepEqual(grants, [{ mqttUsername: 'active', nodeIds: [NODE_ID] }]);
});

test('revoking the last grant renders cleanly instead of blocking cutover', () => {
  const grants = buildOwnerAclGrants([
    { mqttUsername: 'auditprobe', isActive: false, nodeIds: [] },
    { mqttUsername: 'owner', isActive: true, nodeIds: [NODE_ID] },
  ], new Set(), [], []);
  const rendered = renderOwnerAcl(BASE, grants, ['backend'], [], ['backend']);
  assert.equal(rendered.validation.ok, true);
  assert.deepEqual(rendered.validation.emptyManagedUsers, []);
  assert.match(rendered.content, /user owner\n/);
  assert.doesNotMatch(rendered.content, /user auditprobe/);
  assert.match(rendered.content, /user backend\n/);
});

test('allowed-empty and public-feed grants remain managed', () => {
  const grants = buildOwnerAclGrants([
    { mqttUsername: 'readonly', isActive: true, nodeIds: [] },
    { mqttUsername: 'staged', isActive: false, nodeIds: [NODE_ID] },
    { mqttUsername: 'stale', isActive: false, nodeIds: [NODE_ID] },
  ], new Set(['readonly']), [], ['staged']);
  assert.deepEqual(grants.map((grant) => grant.mqttUsername), ['readonly', 'staged']);
  assert.equal(grants[0]?.publicFeedRead, true);
  const rendered = renderOwnerAcl(BASE, grants, ['backend'], ['staged'], ['backend']);
  assert.equal(rendered.validation.ok, true);
  assert.match(rendered.content, /user readonly\ntopic read public\/\+\/\+\/packets/);
  assert.match(rendered.content, /user staged/);
  assert.doesNotMatch(rendered.content, /user stale/);
});

test('explicit public-feed readers outside the snapshot stay managed', () => {
  const grants = buildOwnerAclGrants([], new Set(), ['feed-reader'], []);
  assert.deepEqual(grants, [{ mqttUsername: 'feed-reader', nodeIds: [], publicFeedRead: true }]);
});
