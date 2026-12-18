import assert from 'node:assert/strict';
import test from 'node:test';
import { isValidMapCoord } from '../../utils/pathing.js';
import {
  activeRepeater, defaultOwnerNode, type OwnerNode,
  cleanPacketBody,
  fmtTs, formatCompactTs,
  formatDurationMs,
  formatEpochSeconds,
  formatNeighborAge,
  isOwnerLiveResponse,
  isOwnerSessionResponse,
  nodeRoleLabel,
  ownerLoginCredentials,
  ownerLoginValidationError,
} from './model.js';

test('owner login trims only the username and preserves password whitespace', () => {
  assert.equal(ownerLoginValidationError(' owner ', ' password '), null);
  assert.deepEqual(ownerLoginCredentials(' owner ', ' password '), {
    mqttUsername: 'owner',
    mqttPassword: ' password ',
  });
  assert.match(ownerLoginValidationError('owner', '\tpassword') ?? '', /invalid characters/);
  assert.match(ownerLoginValidationError('owner', 'x'.repeat(129)) ?? '', /too long/);
});

test('owner map coordinate policy rejects placeholders and invalid coordinates', () => {
  assert.equal(isValidMapCoord(51.5, -0.1), true);
  assert.equal(isValidMapCoord(0, 0), false);
  assert.equal(isValidMapCoord(91, 1), false);
  assert.equal(isValidMapCoord(Number.NaN, 1), false);
});

test('owner role and packet presentation remain stable', () => {
  assert.equal(nodeRoleLabel(1), 'Companion');
  assert.equal(nodeRoleLabel(3), 'Room Server');
  assert.equal(nodeRoleLabel(null), 'Repeater');
  assert.equal(cleanPacketBody({
    time: '2026-01-01T00:00:00Z',
    packet_type: 4,
    route_type: 0,
    hop_count: 0,
    packet_hash: null,
    src_node_id: null,
    src_node_name: null,
    sender: null,
    body: '4',
  }), null);
});

test('owner telemetry durations and unsynced epochs are humanized safely', () => {
  assert.equal(formatDurationMs((1 * 24 * 60 + 2 * 60 + 3) * 60_000), '1d 2h 3m');
  assert.equal(formatDurationMs(0), '0m');
  assert.equal(formatDurationMs(null), '—');
  assert.equal(formatEpochSeconds(0), 'Unsynced');
  assert.equal(formatNeighborAge(null), '—');
  assert.equal(formatNeighborAge('2026-08-07T00:00:00.000Z', Date.parse('2026-08-07T01:02:00.000Z')), '1h 2m ago');
});

test('owner response guards reject structurally incomplete payloads', () => {
  assert.equal(isOwnerSessionResponse({ ok: true, dashboard: {} }), false);
  assert.equal(isOwnerLiveResponse({ nodeId: 'aa' }), false);
  assert.equal(isOwnerSessionResponse({
    ok: true,
    dashboard: {
      nodes: [],
    },
  }), true);
  assert.equal(isOwnerSessionResponse({
    ok: true,
    dashboard: {
      nodes: [{
        node_id: 'A'.repeat(64),
        canonicalId: 'A'.repeat(64),
        members: ['A'.repeat(64)],
      }],
    },
  }), true);
  assert.equal(isOwnerSessionResponse({
    ok: true,
    dashboard: {
      nodes: [{ node_id: 'A'.repeat(64) }],
    },
  }), false);
  assert.equal(isOwnerSessionResponse({
    ok: true,
    dashboard: {
      nodes: [{
        node_id: 'A'.repeat(64),
        canonicalId: 'A'.repeat(64),
        members: [42],
      }],
    },
  }), false);
});

test('owner session guards accept an optional MQTT hint and reject malformed diagnostics', () => {
  const response = { ok: true, dashboard: { nodes: [] } };
  const diagnostic = { code: 'MQTT_DEFAULT_TOPIC_ROOT', message: 'Repair the topic root', observedAt: '2026-10-23T12:00:00Z' };
  assert.equal(isOwnerSessionResponse(response), true);
  assert.equal(isOwnerSessionResponse({ ...response, dashboard: { nodes: [], mqttDiagnostic: diagnostic } }), true);
  for (const mqttDiagnostic of [{ ...diagnostic, message: {} }, { ...diagnostic, observedAt: 'invalid' }, { ...diagnostic, code: 'other' }]) {
    assert.equal(isOwnerSessionResponse({ ...response, dashboard: { nodes: [], mqttDiagnostic } }), false);
  }
});

test('active repeaters include the 14-day boundary and exclude pending or invalid reports', () => {
  const now = Date.now();
  const node: OwnerNode = { role: 2, node_id: 'A', canonicalId: 'A', members: ['A'], name: null,
    last_seen: new Date(now - 14 * 86400000).toISOString(), network: 'ukmesh', advert_count: 1,
    lat: null, lon: null, iata: null };
  assert.ok(activeRepeater(node, now));
  assert.equal(activeRepeater(node, now + 1), false);
  assert.equal(activeRepeater({ ...node, pending: true }, now), false);
  assert.equal(activeRepeater({ ...node, role: 1 }, now), false);
  assert.equal(activeRepeater({ ...node, last_seen: null }, now), false);
  assert.equal(activeRepeater({ ...node, last_seen: 'unknown' }, now), false);
  const fresh = { ...node, last_seen: new Date(now).toISOString() };
  assert.equal(defaultOwnerNode([{ ...node, pending: true }, fresh]), fresh);
});

test('owner samples, telemetry and packet reports keep distinct UTC instants across the clock change', () => {
  assert.equal(fmtTs('2026-10-25T01:30:03+01:00'), '25 Oct 2026, 00:30:03 UTC');
  assert.equal(fmtTs('2026-10-25T01:30:03Z'), '25 Oct 2026, 01:30:03 UTC');
  assert.equal(formatCompactTs('2026-07-01T01:00:00+01:00'), '1 Jul, 00:00 UTC');
  assert.equal(formatEpochSeconds(Date.UTC(2026, 0, 1) / 1000), '1 Jan 2026, 00:00:00 UTC');
  assert.equal(formatCompactTs(null), '-');
  assert.equal(fmtTs(null), 'No recent activity');
  assert.equal(fmtTs('invalid'), '—');
  assert.equal(formatEpochSeconds(null), 'Unsynced');
});
