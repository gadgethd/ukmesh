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
  .replace('https://unpkg.com/leaflet@1.9.4/dist/', './vendor/leaflet/')
  .replaceAll('https://unpkg.com/leaflet.markercluster@1.5.3/dist/', './vendor/')
  .replaceAll('https://unpkg.com/leaflet@1.9.4/dist/', './vendor/leaflet/')
  .replace('</head>', '<link rel="stylesheet" href="/ukmesh-theme/tokens.css">\n<link rel="stylesheet" href="ukmesh.css">\n</head>');
await writeFile(join(destination, 'index.html'), html);
