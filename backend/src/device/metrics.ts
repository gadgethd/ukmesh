import { Counter, Gauge, Histogram } from 'prom-client';
import { metricsRegistry } from '../metrics/registry.js';

const registers = [metricsRegistry];
export const outcomes = new Counter({
  name: 'meshcore_device_events_total', help: 'Device events by operation and bounded outcome.',
  labelNames: ['operation','outcome'] as const, registers,
});
export const gauges = new Gauge({
  name: 'meshcore_device_health', help: 'Current signed observer service measurements.',
  labelNames: ['measurement'] as const, registers,
});
export const timeToFirstRx = new Histogram({
  name: 'meshcore_device_first_rx_seconds', help: 'Seconds from registration to first eligible RX.',
  buckets: [10,60,300,900,3600,86400,604800], registers,
});
