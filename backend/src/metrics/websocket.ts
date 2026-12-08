import { Counter, Gauge, Histogram } from 'prom-client';
import { metricsRegistry } from './registry.js';

export const websocketClients = new Gauge({
  name: 'meshcore_websocket_clients',
  help: 'Currently connected WebSocket clients.',
  registers: [metricsRegistry],
});

export const publicLiveOutcomesTotal = new Counter({
  name: 'meshcore_public_live_outcomes_total',
  help: 'Public live events authorized or suppressed at a bounded delivery batch.',
  labelNames: ['phase', 'outcome'] as const,
  registers: [metricsRegistry],
});

export const websocketAdmissionsTotal = new Counter({
  name: 'meshcore_websocket_admissions_total',
  help: 'WebSocket handshake decisions by bounded outcome.',
  labelNames: ['outcome'] as const,
  registers: [metricsRegistry],
});

export const websocketCursorResets = new Counter({
  name: 'meshcore_websocket_cursor_resets_total',
  help: 'Public WebSocket cursors reset because their journal history is unavailable.',
  labelNames: ['format'] as const,
  registers: [metricsRegistry],
});

export const websocketPacketDeliveryAge = new Histogram({
  name: 'meshcore_websocket_packet_delivery_age_seconds',
  help: 'Age of the oldest authorized packet in each delivered journal frame.',
  labelNames: ['format'] as const,
  buckets: [0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 900, 1800],
  registers: [metricsRegistry],
});

export const websocketSnapshotAge = new Histogram({
  name: 'meshcore_websocket_snapshot_age_seconds',
  help: 'Age of a public WebSocket initial snapshot when sent.',
  labelNames: ['format'] as const,
  buckets: [0.1, 0.5, 1, 2, 5, 10, 30, 60, 120],
  registers: [metricsRegistry],
});
