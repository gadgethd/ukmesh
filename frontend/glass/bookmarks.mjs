import { createHash } from 'node:crypto';

// Only the original twelve-site file lacked IDs. Its published row numbers
// became bookmarks. Never infer numbers from the order of a later directory.
const legacyNames = 'e03f87167f398838bcfdf95df3030de8a61405bb1e637e812ddb0b3ea359a38e';

export function prepareBookmarks(records, others, recent) {
  if (records.some(site => !Object.hasOwn(site, 'id'))) {
    const names = JSON.stringify(records.map(site => site.name));
    if (records.some(site => Object.hasOwn(site,'id')) ||
        createHash('sha256').update(names).digest('hex') !== legacyNames) {
      throw new Error('Include stable numeric IDs for the updated archive. Leave withdrawn IDs unused.');
    }
    records = records.map((site, id) => ({...site, id}));
  }
  const names = new Map();
  for (const {id, name} of [...records, ...others]) {
    if (!Number.isSafeInteger(id) || id < 0 || names.has(id)) throw new Error('Invalid or repeated archive ID');
    names.set(id, name);
  }
  if (recent.some(site => !names.has(site.index) || names.get(site.index) !== site.name)) {
    throw new Error('Recent activity links do not match the archive');
  }
  return records;
}
