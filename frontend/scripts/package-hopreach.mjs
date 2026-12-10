import { copyFile, cp, mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

const [source, destination] = process.argv.slice(2);
if (!source || !destination) throw new Error('Expected the HopReach source assets and output directory.');

const scripts = [
  'app', 'evidence', 'meshsim-bridge', 'meshsim-scenario', 'meshsim-worker', 'planner',
  'planner-worker', 'propagation', 'simulator', 'terrain', 'wasm-bridge', 'wasm_exec',
];
await mkdir(join(destination, 'vendor'), { recursive: true });
await Promise.all([
  ...[...scripts.map(name => name + '.js'), 'hopreach.wasm', 'style.css', 'ukmesh.css', 'LICENSE']
    .map(name => copyFile(join(source, name), join(destination, name))),
  copyFile(join(source, 'ukmesh-config.js'), join(destination, 'config.js')),
  cp('node_modules/leaflet/dist', join(destination, 'vendor/leaflet'), {
    recursive: true, filter: path => !path.endsWith('.map') && !path.endsWith('-src.js') && !path.endsWith('.esm.js'),
  }),
  ...['MarkerCluster.css', 'MarkerCluster.Default.css', 'leaflet.markercluster.js'].map(name =>
    copyFile(join('node_modules/leaflet.markercluster/dist', name), join(destination, 'vendor', name))),
  copyFile('node_modules/leaflet/LICENSE', join(destination, 'vendor/LICENSE.leaflet')),
  copyFile('node_modules/leaflet.markercluster/MIT-LICENCE.txt', join(destination, 'vendor/LICENSE.markercluster')),
]);

const document = await readFile(join(source, 'index.html'), 'utf8');
const html = document
  .replace('<title>ScotMesh Repeater Coverage</title>', '<title>HopReach | UK Mesh</title>\n<meta name="robots" content="noindex">')
  .replaceAll('https://unpkg.com/leaflet@1.9.4/dist/', './vendor/leaflet/')
  .replaceAll('https://unpkg.com/leaflet.markercluster@1.5.3/dist/', './vendor/')
  .replace('Replay a real CoreScope packet', 'Replay a public packet')
  .replace('id="sim-corescope-link" href="https://github.com/A13xB0/hopreach" target="_blank" rel="noopener">CoreScope',
    'id="sim-corescope-link" href="/feed/packets" target="_blank" rel="noopener noreferrer">UK Mesh packets')
  .replace('Packet hash or CoreScope link', 'Public packet hash')
  .replace('CoreScope observed (real repeaters only)', 'UK Mesh observations (public repeaters)')
  .replace('Observed here by CoreScope', 'Observed here by UK Mesh')
  .replace(/^[^\S\n]*<(?:button|div) id="plan-share(?:-result)?"[^>]*>[^<]*<\/(?:button|div)>\n/gm, '')
  .replace('📍 Add repeater', 'Add repeater')
  .replace('✎ Adjust repeater', 'Adjust repeater')
  .replace('👁 Check line of sight', 'Check line of sight')
  .replace('🔗 Connect repeaters', 'Connect repeaters')
  .replace('▱ Cover an area', 'Cover an area')
  .replace('</header>', '<a class="ukmesh-source" href="https://github.com/gadgethd/ukmesh/blob/ukmesh-dev/rf-coverage/SOURCE-OFFER.md" target="_blank" rel="noopener noreferrer">HopReach source</a>\n</header>')
  .replace('</head>', '<link rel="stylesheet" href="/ukmesh-theme/tokens.css">\n<link rel="stylesheet" href="ukmesh.css">\n</head>');
await writeFile(join(destination, 'index.html'), html);
