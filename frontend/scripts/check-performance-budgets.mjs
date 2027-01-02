import { gzipSync } from 'node:zlib';
import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';

const KIB = 1024;
const outputDir = path.resolve('dist/assets');
const files = await readdir(outputDir);
const { target = 'combined', publicGuided = false } = JSON.parse(await readFile(path.resolve('dist/build-target.json'), 'utf8'));
const devTarget = target === 'dev-website';
const flasherScript = (file) => /^(?:McrsFlashPage|LinkExistingRepeater|espFlasher|esptool)-[^.]+\.js$/.test(file);
const flasherStyles = (file) => /^McrsFlashPage-[^.]+\.css$/.test(file);
const signedWebsite = target === 'public-website' && publicGuided === true;
const guidedScript = file => /^(?:PublicMcrsFlashPage|GuidedFlasher|studio|RegistrationDeadline|OwnerVerification|LocationMap)-[^.]+\.js$/.test(file);
const guidedStyles = file => /^(?:mcrs-flash|GuidedFlasher|OwnerVerification)-[^.]+\.css$/.test(file);
const websiteTarget = target === 'public-website' || target === 'dev-website';

async function measure(matcher) {
  const selected = files.filter(matcher);
  const buffers = await Promise.all(selected.map((file) => readFile(path.join(outputDir, file))));
  return {
    files: selected,
    raw: buffers.reduce((total, buffer) => total + buffer.byteLength, 0),
    gzip: buffers.reduce((total, buffer) => total + gzipSync(buffer).byteLength, 0),
  };
}

const budgets = [
  {
    name: 'main App chunk',
    measure: await measure((file) => /^App-[^.]+\.js$/.test(file)),
    raw: 900 * KIB,
    gzip: 260 * KIB,
    exactlyOne: !websiteTarget,
    forbidden: websiteTarget,
  },
  {
    name: 'MapLibre renderer chunks',
    measure: await measure((file) => /^maplibre-[^.]+\.js$/.test(file)
      && !file.startsWith('maplibre-gl-worker-')),
    raw: 820 * KIB,
    gzip: 225 * KIB,
    atLeastOne: true,
  },
  {
    name: 'Recharts chunk',
    measure: await measure((file) => /^recharts-[^.]+\.js$/.test(file)),
    raw: 400 * KIB,
    gzip: 110 * KIB,
    exactlyOne: true,
  },
  {
    name: 'website and app JavaScript',
    measure: await measure((file) => file.endsWith('.js') && !flasherScript(file) && !guidedScript(file)),
    // The two website artifacts also ship the on-demand statistics page.
    // Its cold graph is checked separately and other route limits still apply.
    raw: (websiteTarget ? 3_006 : 2_900) * KIB,
    // 875 -> 877 KiB for the repeater detail panels (signal/link health and
    // site conditions), which add ~3 KiB raw / ~0.4 KiB gzip. Keep this tight:
    // the next addition that needs more should remove something else first.
    gzip: (websiteTarget ? 877 : 850) * KIB,
  },
  {
    name: 'website and app CSS',
    measure: await measure((file) => file.endsWith('.css') && !flasherStyles(file) && !guidedStyles(file)),
    raw: 230 * KIB,
    gzip: (websiteTarget ? 43 : 42) * KIB,
  },
  {
    name: 'MCRS serial tooling and conventional DEV setup',
    measure: await measure(flasherScript),
    raw: 390 * KIB,
    gzip: 160 * KIB,
    atLeastOne: devTarget || signedWebsite,
    forbidden: !devTarget && !signedWebsite,
  },
  {
    name: 'Signed registration, verification and board viewer JavaScript',
    measure: await measure(guidedScript),
    raw: 700 * KIB,
    gzip: 196 * KIB,
    atLeastOne: signedWebsite,
    forbidden: !signedWebsite,
  },
  {
    name: 'Signed registration and verification CSS',
    measure: await measure(guidedStyles),
    raw: 27 * KIB,
    gzip: 7 * KIB,
    atLeastOne: signedWebsite,
    forbidden: !signedWebsite,
  },
  {
    name: 'DEV-only MCRS flasher CSS',
    measure: await measure(flasherStyles),
    raw: 5 * KIB,
    gzip: 2 * KIB,
    exactlyOne: devTarget,
    forbidden: !devTarget,
  },
];

let failed = false;
for (const budget of budgets) {
  const rawKib = budget.measure.raw / KIB;
  const gzipKib = budget.measure.gzip / KIB;
  const missing = (budget.exactlyOne && budget.measure.files.length !== 1)
    || (budget.atLeastOne && budget.measure.files.length === 0)
    || (budget.forbidden && budget.measure.files.length > 0);
  const exceeds = budget.measure.raw > budget.raw || budget.measure.gzip > budget.gzip;
  const status = missing || exceeds ? 'FAIL' : 'PASS';
  console.log(
    `${status} ${budget.name}: ${rawKib.toFixed(1)} KiB raw / ${gzipKib.toFixed(1)} KiB gzip`
      + ` (limits ${(budget.raw / KIB).toFixed(0)} / ${(budget.gzip / KIB).toFixed(0)})`,
  );
  if (missing) {
    console.error(`Expected ${budget.exactlyOne ? 'exactly one' : 'at least one'} matching asset, found: ${budget.measure.files.join(', ') || 'none'}`);
  }
  failed ||= missing || exceeds;
}

if (failed) process.exitCode = 1;
