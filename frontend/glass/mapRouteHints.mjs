// Follow only static imports. Each page loads its WebGL renderer separately,
// after the controls paint, and no other route should download either map.
function staticFiles(manifest, ...roots) {
  const files = new Set();
  const seen = new Set();
  function visit(id) {
    const chunk = manifest[id];
    if (!chunk || seen.has(id)) return;
    seen.add(id);
    for (const dependency of chunk.imports ?? []) visit(dependency);
    files.add(chunk.file);
    for (const style of chunk.css ?? []) files.add(style);
  }
  roots.forEach(visit);
  return files;
}

// The same index serves every URL. Keep these hints inert until the entry
// script chooses a route, without fetching the manifest in the browser.
export function mapRouteHints(manifest) {
  const initial = staticFiles(manifest, 'index.html');
  const tag = (name, files) => {
    const urls = [...files]
      .filter(file => !initial.has(file) && /^assets\/[\w.-]+\.(js|css)$/.test(file))
      .map(file => '/' + file);
    return urls.length ? `<meta name="glass-${name}" content="${urls.join(' ')}">` : '';
  };
  const controls = ['Regions', 'Topology'].map(name => {
    const page = `src/pages/${name}Page.tsx`;
    if (!manifest[page]) return '';
    const files = staticFiles(manifest, 'src/components/app/PublicWebsite.tsx', 'src/pages/ukmesh/UKLayout.tsx', page);
    return tag(name.toLowerCase(), files);
  });
  // Only the two shared, named Vite chunks. Worker, map components and
  // styles stay with the lazy import. No source paths enter the page.
  const core = Object.values(manifest)
    .filter(chunk => chunk.name === 'maplibre' || chunk.name === 'map-math')
    .map(chunk => chunk.file);
  return [...controls, tag('map-core', core)].filter(Boolean).join('\n    ');
}
