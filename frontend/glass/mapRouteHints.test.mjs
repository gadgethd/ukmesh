import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mapRouteHints } from './mapRouteHints.mjs';

test('the shell and selected page share static files without preloading the entry or renderer', () => {
  const site = 'src/components/app/PublicWebsite.tsx';
  const manifest = {
    'index.html': { file: 'assets/index.js', imports: ['react'], css: ['assets/index.css'] },
    react: { file: 'assets/react.js' },
    router: { file: 'assets/router.js', imports: ['react'] },
    [site]: { file: 'assets/site.js', imports: ['router'], css: ['assets/site.css'], dynamicImports: ['tools'] },
    'src/pages/ukmesh/UKLayout.tsx': { file: 'assets/layout.js', imports: [site], css: ['assets/layout.css'] },
    'src/pages/RegionsPage.tsx': { file: 'assets/regions.js', imports: [site], dynamicImports: ['map'] },
    'src/pages/TopologyPage.tsx': { file: 'assets/topology.js', imports: ['router'], dynamicImports: ['map'] },
    map: { file: 'assets/map.js', css: ['assets/map.css'] },
    tools: { file: 'assets/tools.js' },
  };
  const shared = '/assets/router.js /assets/site.js /assets/site.css /assets/layout.js /assets/layout.css';
  assert.deepEqual(mapRouteHints(manifest).split(/\n\s*/), [
    `<meta name="glass-regions" content="${shared} /assets/regions.js">`,
    `<meta name="glass-topology" content="${shared} /assets/topology.js">`,
  ]);
});

test('only generated same-origin scripts and styles may enter the hints', () => {
  const hints = mapRouteHints({
    'src/pages/RegionsPage.tsx': {
      file: 'assets/page.js',
      css: ['assets/page.css', '/api/location', 'https://example.com/style.css', 'assets/../other.css'],
    },
  });
  assert.equal(hints.trim(), '<meta name="glass-regions" content="/assets/page.js /assets/page.css">');
});

test('the second hint contains only the named shared libraries, without workers or source paths', () => {
  const hints = mapRouteHints({
    '/build/a': { name: 'maplibre', file: 'assets/maplibre-core.js' },
    '/build/b': { name: 'map-math', file: 'assets/map-math.js' },
    '/build/c': { name: 'maplibre-gl-worker', file: 'assets/worker.js' },
    '/build/d': { name: 'RegionsMap', file: 'assets/RegionsMap.js' },
  });
  assert.equal(hints, '<meta name="glass-map-core" content="/assets/maplibre-core.js /assets/map-math.js">');
});
