import { initializeMetrics } from './metrics/runtime.js';
import assert from 'node:assert/strict';
import test from 'node:test';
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
      assert.ok(ALLOWED_LABEL_NAMES.has(label), `${metric.name} has unreviewed label ${label}`);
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
