// The Health Check writer publishes both documents by same-directory rename.
// Keep both descriptors open until their names have been checked together.
const fs = require('node:fs');
const path = require('node:path');
const fields = [
  ['observer.json', process.env.OBSERVERS_FILE],
  ['session-results.json', process.env.RESULTS_FILE],
];

function capture(directory) {
  const handles = [];
  try {
    for (const [name, configured] of fields) {
      const file = path.join(directory, name);
      if (configured && path.resolve(configured) !== file) throw Error();
      const fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
      handles.push({ name, file, fd, stat: fs.fstatSync(fd, { bigint: true }) });
    }
    const snapshot = {};
    for (const { name, fd, stat } of handles) {
      if (!stat.isFile()) throw Error();
      const body = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(fs.readFileSync(fd));
      const data = JSON.parse(body);
      if (name === 'observer.json' ? !data || typeof data !== 'object' || Array.isArray(data)
        : !Array.isArray(data) && !Array.isArray(data?.sessions)) throw Error();
      snapshot[name] = body;
    }
    for (const { file, stat } of handles) {
      const current = fs.lstatSync(file, { bigint: true });
      if (current.ino !== stat.ino || current.dev !== stat.dev || current.ctimeNs !== stat.ctimeNs) return;
    }
    return snapshot;
  } finally {
    for (const { fd } of handles) fs.closeSync(fd);
  }
}

try {
  let result;
  for (let attempt = 0; attempt < 5 && !result; attempt++) result = capture(process.argv[2]);
  if (!result) throw Error();
  process.stdout.write(JSON.stringify(result));
} catch {
  // A JSON parser error can include a fragment of the original document.
  console.error('Could not capture consistent Health Check state');
  process.exitCode = 1;
}
