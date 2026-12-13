const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

test('CoreScope website serves node and analytics reads from the public projection', () => {
  const config = fs.readFileSync(path.join(__dirname, 'origins.conf'), 'utf8');
  const pattern = config.split('location ~ "').map(line => line.split('"')[0])
    .find(line => line.startsWith('^/tools/corescope/api/'));
  const route = new RegExp(pattern);
  const node = 'nodes/' + 'ab'.repeat(32);
  for (const endpoint of ['reach', 'analytics', 'hop_analytics', 'battery', 'paths', 'neighbors', 'health', 'clock-skew']) {
    assert.match('/tools/corescope/api/' + node + '/' + endpoint, route);
  }
  for (const endpoint of ['analytics/rf', 'analytics/channels', 'analytics/hash-sizes', 'analytics/topology',
    'analytics/hash-collisions', 'analytics/relay-airtime-share', 'nodes/network-status', 'network-status', 'scope-stats', 'stats', 'config/areas']) {
    assert.match('/tools/corescope/api/' + endpoint, route);
  }
  for (const endpoint of ['nodes/abc/reach', node + '/other', 'analytics/unknown', 'debug/affinity']) {
    assert.doesNotMatch('/tools/corescope/api/' + endpoint, route);
  }
  assert.ok(config.includes('location /tools/corescope/api/ { return 404; }'));
});
