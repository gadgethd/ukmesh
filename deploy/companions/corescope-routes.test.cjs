const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

test('the isolated DEV map can load its controls with read-only requests', () => {
  const config = fs.readFileSync(path.join(__dirname, 'dev-tool-locations.conf'), 'utf8');
  const block = config.split('\n}').find(part => part.includes('^/tools/corescope/api/'));
  const route = new RegExp(block.match(/location ~ "([^"]+)"/)[1]);
  for (const endpoint of ['config/cache', 'config/areas', 'config/geo-filter', 'stats',
    'analytics/neighbor-graph', 'packets/timestamps', 'packets/123', 'nodes/search']) {
    assert.match('/tools/corescope/api/' + endpoint, route);
  }
  for (const endpoint of ['config', 'config/areas/polygons', 'config/admin', 'stats/private',
    'analytics/unknown', 'analytics/neighbor-graph/edit', 'packets/observations',
    'packets/timestamps/extra', 'mqtt/status', 'nodes/invalid']) {
    assert.doesNotMatch('/tools/corescope/api/' + endpoint, route);
  }
  assert.ok(block.includes('if ($request_method !~ ^(GET|HEAD)$) { return 405; }'));
  assert.ok(block.includes('proxy_set_header Authorization "";'));
  assert.ok(block.includes('proxy_set_header Cookie "";'));
  assert.ok(block.includes('proxy_hide_header Set-Cookie;'));
});

test('CoreScope website serves node and analytics reads from the public projection', () => {
  const config = fs.readFileSync(path.join(__dirname, 'origins.conf'), 'utf8');
  const pattern = config.split('location ~ "').map(line => line.split('"')[0])
    .find(line => line.startsWith('^/tools/corescope/api/'));
  const route = new RegExp(pattern);
  const node = 'nodes/' + 'ab'.repeat(32);
  const observer = 'observers/' + 'ABcd'.repeat(16);
  for (const suffix of ['', '/analytics', '/metrics']) {
    assert.match('/tools/corescope/api/' + observer + suffix, route);
  }
  for (const endpoint of ['reach', 'analytics', 'hop_analytics', 'battery', 'paths', 'neighbors', 'health', 'clock-skew']) {
    assert.match('/tools/corescope/api/' + node + '/' + endpoint, route);
  }
  for (const endpoint of ['analytics/rf', 'analytics/channels', 'analytics/hash-sizes', 'analytics/topology',
    'analytics/hash-collisions', 'analytics/relay-airtime-share', 'nodes/network-status', 'network-status', 'scope-stats', 'scope-audit', 'stats', 'config/areas',
    'config/geo-filter', 'iata-coords', 'packets/timestamps', 'packets/123', 'packets/aBcD0123456789ef',
    'channels', 'known-channels', 'channels/%23test/messages', 'channels/Public/messages',
    'observers/clock-skew', 'analytics/subpaths']) {
    assert.match('/tools/corescope/api/' + endpoint, route);
  }
  for (const endpoint of ['nodes/abc/reach', node + '/other', 'analytics/unknown', 'debug/affinity',
    'observers/abc', observer + '/other', observer + '0', 'packets/observations', 'packets/abcdef', 'packets/abcdefabcdefabcg', 'mqtt/status', 'channels/x', 'channels/x/messages/extra', 'channels/a/b/messages', 'known-channels/extra', 'scope-audits', 'scope-audit/extra']) {
    assert.doesNotMatch('/tools/corescope/api/' + endpoint, route);
  }
  assert.ok(config.includes('location /tools/corescope/api/ { return 404; }'));
});

test('the release pin versions mounted assets and the older image fallback stays uncached', () => {
  const dockerfile = fs.readFileSync(path.join(__dirname, '../../Dockerfile.corescope'), 'utf8');
  assert.ok(dockerfile.includes('s/__BUST__/$COMPANION_REVISION/g'));
  const config = fs.readFileSync(path.join(__dirname, 'origins.conf'), 'utf8').split('listen 8083;')[1];
  assert.ok(config.includes('add_header Cache-Control "no-store" always'));
  assert.match(config, /sub_filter '__BUST__' 'ukmesh-\d+';/);
});
