/**
 * Build the isolated DEV website with the shared frontend toolchain.
 * Stage only in a temporary directory. Public, dashboard and normal DEV builds
 * never resolve an experimental page or any local archive inputs.
 */
import { cpSync, copyFileSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { execFileSync, spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { renderProjectVersions } from '../glass/openSource.mjs';
import { example } from '../glass/example.mjs';
import { prepareBookmarks } from '../glass/bookmarks.mjs';
import { mapRouteHints } from '../glass/mapRouteHints.mjs';

const frontend = fileURLToPath(new URL('../', import.meta.url));
const command = process.argv[2] || 'build';
if (!['build', 'test', 'browser'].includes(command)) throw Error('Choose build, test or browser');
if (process.env.VITE_BUILD_TARGET && process.env.VITE_BUILD_TARGET !== 'dev-website') {
  throw Error('Glass is a DEV website build');
}
const archive = process.env.UKMESH_GLASS_ARCHIVE && resolve(process.env.UKMESH_GLASS_ARCHIVE);
const temporary = mkdtempSync(join(tmpdir(), 'ukmesh-glass-'));
const cwd = join(temporary, 'frontend');
const env = {
  ...process.env,
  VITE_BUILD_TARGET: 'dev-website', VITE_SITE: 'dev', VITE_NETWORK: 'test',
  VITE_DEV_TOOL_EMBEDS: 'true', VITE_HOPREACH_ENABLED: 'true',
  VITE_DEV_MQTT_URL: 'wss://dev.ukmesh.com/mqtt', VITE_SITE_DISPLAY_NAME: 'UK Mesh',
  VITE_SITE_APP_URL: 'https://dev.ukmesh.com/live-map', VITE_SITE_HOME_URL: 'https://dev.ukmesh.com',
  UKMESH_GLASS_ARCHIVE: archive || '',
};
function run(bin, ...args) {
  execFileSync(join(frontend, 'node_modules/.bin', bin), args, { cwd, env, stdio: 'inherit' });
}
function build(destination) {
  run('vite', 'build', '--base=/', '--outDir', destination, '--emptyOutDir');
  const manifest = JSON.parse(readFileSync(join(destination, '.vite/manifest.json'), 'utf8'));
  const index = join(destination, 'index.html');
  writeFileSync(index, readFileSync(index, 'utf8').replace('</head>', `  ${mapRouteHints(manifest)}\n  </head>`));
}
try {
  mkdirSync(cwd);
  symlinkSync(resolve(frontend, '../contracts'), join(temporary, 'contracts'), 'dir');
  for (const dir of ['node_modules', 'test', 'public']) {
    symlinkSync(join(frontend, dir), join(cwd, dir), 'dir');
  }
  for (const file of ['package.json', 'tsconfig.json', 'vite.config.ts', 'src', 'glass/index.html', 'glass/src']) {
    cpSync(join(frontend, file), join(cwd, file.replace(/^glass\//, '')), { recursive: true });
  }
  renderProjectVersions(resolve(frontend, '..'), join(cwd, 'src/pages/content/open-source.html'));
  const target = join(cwd, 'src/pages/ukmesh');
  if (archive) {
    for (const file of ['records', 'repeater-directory', 'recent-records', 'density', 'region-snapshot', 'relay-areas', 'repeater-paths']) {
      copyFileSync(join(archive, file + '.json'), join(target, file + '.json'));
    }
    for (const file of readdirSync(join(archive, 'weather'))) {
      if (/^[\w-]+\.png$/.test(file) || file === 'index.json') {
        copyFileSync(join(archive, 'weather', file), join(target, 'weather', file));
      }
    }
  } else {
    console.info('Using example relays. Set UKMESH_GLASS_ARCHIVE to include the dated public DEV data.');
    example(target);
  }
  const read = name => JSON.parse(readFileSync(join(target, name + '.json'), 'utf8'));
  const records = prepareBookmarks(read('records'), read('repeater-directory'), read('recent-records'));
  writeFileSync(join(target, 'records.json'), JSON.stringify(records));
  // The homepage needs the named scope totals, never the footprints or the
  // location of each relay. A single packet can have several relay reports.
  const busiest = read('region-snapshot')
    .filter(row => row.packetsTotal >= 4)
    .map(({ name, packetsTotal }) => ({ name, packetsTotal }))
    .sort((a, b) => b.packetsTotal - a.packetsTotal)
    .slice(0, 10);
  writeFileSync(join(target, 'home-regions.json'), JSON.stringify(busiest));
  run('tsc', '--noEmit', '--tsBuildInfoFile', join(temporary, 'check.tsbuildinfo'));
  if (command === 'test') {
    const tests = readdirSync(join(cwd, 'src'), { recursive: true })
      .filter(path => path.endsWith('.test.ts') && !path.endsWith('.browser.test.ts'))
      .map(path => join('src', path));
    run('tsx', '--test', '--test-concurrency=2', join(frontend, 'glass/bookmarks.test.mjs'),
      join(frontend, 'glass/mapRouteHints.test.mjs'), ...tests);
  } else if (command === 'browser') {
    // Keep the preview and mocked device tests off the running DEV site.
    build(join(cwd, 'dist'));
    const { preview } = await import('vite');
    const server = await preview({ root: cwd, configFile: false, preview: { host: '127.0.0.1', port: 0 } });
    try {
      const origin = 'http://127.0.0.1:' + server.httpServer.address().port;
      // The shared flasher also runs in Glass. Other shared suites target the
      // regular site, so discover additional journeys in the overlay only.
      const suites = [
        join(frontend, 'scripts/glass-probes.test.mjs'),
        'src/features/mcrs/McrsFlashPage.browser.test.ts',
        ...readdirSync(join(frontend, 'glass/src'), { recursive: true })
          .filter(path => path.endsWith('.browser.test.ts'))
          .sort().map(path => join('src', path)),
      ];
      await new Promise((resolve, reject) => {
        const child = spawn(process.execPath, ['--import', 'tsx', '--test', '--test-concurrency=1', ...suites], {
          cwd, stdio: 'inherit',
          env: { ...env, UKMESH_GLASS_BROWSER: '1', UKMESH_BROWSER_TESTS: '1', UKMESH_BROWSER_BASE_URL: origin },
        });
        child.on('error', reject);
        child.on('exit', code => code === 0 ? resolve() : reject(new Error('Glass browser tests failed')));
      });
    } finally {
      await server.close();
    }
  } else {
    build(join(frontend, env.VITE_GUIDED_MCRS==='true' ? 'glass/guided-dist' : 'glass/dist'));
  }
} finally {
  rmSync(temporary, { recursive: true, force: true });
}
