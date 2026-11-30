import { Gauge, Histogram } from 'prom-client';
import { metricsRegistry } from './registry.js';

export const mapSuppressedNodes = new Gauge({
  name: 'meshcore_map_suppressed_nodes',
  help: 'Stale co-located nodes excluded from the public map at the last refresh.',
  registers: [metricsRegistry],
});

export const mapStageDuration = new Histogram({
  name: 'meshcore_map_stage_duration_seconds',
  help: 'Map request and dispatched read timings by page position and stage.',
  labelNames: ['page', 'stage'] as const,
  buckets: [0.0005, 0.001, 0.002, 0.004, 0.008, 0.016, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1],
  registers: [metricsRegistry],
});
