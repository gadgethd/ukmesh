import { initializeMetrics } from './metrics/runtime.js';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import type { Request, Response } from 'express';
import { observeHttpRequest, publicRouteDuration } from './metrics/http.js';
import { boundedAnalysisWorkloadLabel, boundedNetworkMetricLabel } from './metrics/labels.js';
import { metricsRegistry } from './metrics/registry.js';
import { setPrivacyGenerationHealthCollector } from './metrics/privacy.js';

initializeMetrics();

const ALLOWED_LABEL_NAMES = new Set([
  'cache',
  'check',
  'dataset',
  'method',
  'network',
  'operation',
  'outcome',
  'phase',
  'page',
  'stage',
  'pool',
  'route',
  'state',
  'status',
  'status_class',
  'table',
  'kind',
  'major',
  'minor',
  'patch',
  'space',
  'type',
  'version',
  'worker',
  'workload',
]);

test('metrics use only reviewed low-cardinality labels and fit the scrape budget', async () => {
  for (const metric of metricsRegistry.getMetricsAsArray()) {
    const labelNames = (
      metric as unknown as { labelNames?: string[] }
    ).labelNames ?? [];
    const maxLabels = metric.name.startsWith('meshcore_process_') ? 4 : 3;
    assert.ok(labelNames.length <= maxLabels, `${metric.name} has too many labels`);
    for (const label of labelNames) {
      const socketFormat = label === 'format' && [
        'meshcore_websocket_cursor_resets_total',
        'meshcore_websocket_packet_delivery_age_seconds',
        'meshcore_websocket_snapshot_age_seconds',
      ].includes(metric.name);
      assert.ok(socketFormat || ALLOWED_LABEL_NAMES.has(label), `${metric.name} has unreviewed label ${label}`);
    }
  }
  const scrape = await metricsRegistry.metrics();
  assert.ok(Buffer.byteLength(scrape) <= 512 * 1024, 'metrics scrape exceeds 512 KiB');
  for (const forbidden of ['node_id=', 'owner=', 'webhook_url=', 'packet_hash=', 'exception=']) {
    assert.equal(scrape.includes(forbidden), false, `scrape leaked high-cardinality label ${forbidden}`);
  }
});

test('dynamic metric dimensions collapse unknown values into bounded buckets', () => {
  assert.equal(boundedNetworkMetricLabel('ukmesh'), 'ukmesh');
  assert.equal(boundedNetworkMetricLabel('customer-created-network'), 'other');
  assert.equal(boundedAnalysisWorkloadLabel('run-123456'), 'other');
});

test('public read latency records route templates and excludes identifiers and query values', async () => {
  const node = 'AB'.repeat(32);
  const packet = 'D2'.repeat(32);
  const record = (originalUrl: string, method = 'GET') => {
    const response = Object.assign(new EventEmitter(), { statusCode: 200 });
    observeHttpRequest({ originalUrl, method } as Request, response as unknown as Response, () => {});
    response.emit('finish');
    response.emit('close');
  };
  record(`/api/nodes/${node}/history?observer=fixture-only`);
  record(`/api/nodes/${node}/links`);
  record(`/api/packets/${packet}`);
  record('/api/packets/recent?observer=fixture-only');
  record('/api/packets/unknown-identifier');
  record(`/api/nodes/${node}/history`, 'POST');

  const { values } = await publicRouteDuration.get();
  const counters = values.filter(value => value.metricName?.endsWith('_count'));
  assert.deepEqual(counters.map(({ labels, value }) => [labels.route, value]), [
    ['/api/nodes/:id/history', 1], ['/api/nodes/:id/links', 1], ['/api/packets/:hash', 1], ['/api/packets/recent', 1],
  ]);
});

test('F14 follow-up inflight and drop metrics appear in the served registry', async () => {
  const scrape = await metricsRegistry.metrics();
  assert.match(scrape, /meshcore_mqtt_post_persist_inflight/);
  assert.match(scrape, /meshcore_mqtt_post_persist_dropped_total/);
});

test('privacy generation metric is a single boolean and fails closed on collector errors', async () => {
  setPrivacyGenerationHealthCollector(async () => true);
  assert.match(await metricsRegistry.metrics(), /\nmeshcore_privacy_generation_healthy 1\n/);
  setPrivacyGenerationHealthCollector(async () => false);
  assert.match(await metricsRegistry.metrics(), /\nmeshcore_privacy_generation_healthy 0\n/);
  setPrivacyGenerationHealthCollector(async () => { throw new Error('private diagnostics'); });
  assert.match(await metricsRegistry.metrics(), /\nmeshcore_privacy_generation_healthy 0\n/);
});
