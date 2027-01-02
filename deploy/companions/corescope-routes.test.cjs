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
    'observers/clock-skew', 'analytics/subpaths',
    // Public-page reads that used to 404 behind the allowlist: the nav
    // version badge (/api/health), the observability panels (/api/mqtt/status,
    // /api/perf*), reported-name repeaters on the map (/api/nodes/reported),
    // the audio lab buckets and the map's hop resolver.
    'health', 'mqtt/status', 'nodes/reported', 'audio-lab/buckets',
    'perf', 'perf/io', 'perf/sqlite', 'perf/write-sources', 'resolve-hops']) {
    assert.match('/tools/corescope/api/' + endpoint, route);
  }
  for (const endpoint of ['nodes/abc/reach', node + '/other', 'analytics/unknown', 'debug/affinity',
    'observers/abc', observer + '/other', observer + '0', 'packets/abcdef', 'packets/abcdefabcdefabcg', 'channels/x', 'channels/x/messages/extra', 'channels/a/b/messages', 'known-channels/extra', 'scope-audits', 'scope-audit/extra', 'perf/reset', 'audio-lab/other']) {
    assert.doesNotMatch('/tools/corescope/api/' + endpoint, route);
  }
  assert.ok(config.includes('location /tools/corescope/api/ { return 404; }'));
});

test('public API reads keep the GET/HEAD method guard inside the allowlist location', () => {
  const config = fs.readFileSync(path.join(__dirname, 'origins.conf'), 'utf8');
  const block = config.split('listen 8083;')[1];
  assert.ok(!block.split('location')[0].includes('request_method'),
    'the server-wide method guard must not run before the POST compute location');
  assert.ok(block.includes('if ($request_method !~ ^(GET|HEAD)$) { return 405; }'));
});

test('the decoder, path inspector and observation batch POSTs are the only POST routes', () => {
  const config = fs.readFileSync(path.join(__dirname, 'origins.conf'), 'utf8');
  const pattern = config.split('location ~ "').map(line => line.split('"')[0])
    .find(line => line.startsWith('^/tools/corescope/api/(?:decode'));
  assert.ok(pattern, 'POST API location missing');
  const postRoute = new RegExp(pattern);
  for (const endpoint of ['decode', 'paths/inspect', 'packets/observations']) {
    assert.match('/tools/corescope/api/' + endpoint, postRoute);
  }
  for (const endpoint of ['admin/stats', 'decode/extra', 'paths', 'packets', 'nodes', 'perf/reset']) {
    assert.doesNotMatch('/tools/corescope/api/' + endpoint, postRoute);
  }
});

test('the release pin versions mounted assets and the older image fallback stays uncached', () => {
  const dockerfile = fs.readFileSync(path.join(__dirname, '../../Dockerfile.corescope'), 'utf8');
  assert.ok(dockerfile.includes('s/__BUST__/$COMPANION_REVISION/g'));
  const config = fs.readFileSync(path.join(__dirname, 'origins.conf'), 'utf8').split('listen 8083;')[1];
  assert.ok(config.includes('add_header Cache-Control "no-store" always'));
  assert.match(config, /sub_filter '__BUST__' 'ukmesh-\d+';/);
});
