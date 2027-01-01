import 'node:process';
import { pathToFileURL } from 'node:url';
import { loadPublicChannelConfig, type PublicChannelConfig } from '../spam/publicChannelConfig.js';
import { PublicChannelStore } from '../spam/publicChannelStore.js';
import { syncPublicChannelLists } from '../spam/publicChannelWorker.js';
import type { ChannelListKind } from '../spam/publicChannelLists.js';

interface CliFile {
  file: string;
  kind: ChannelListKind;
  source?: string;
}

function usage(): string {
  return [
    "Usage: node dist/tools/importPublicChannels.js [options]",
    '',
    'Imports documented public-channel lists into the separate Spam Watch SQLite database.',
    '  --db <path>             Override SPAM_PUBLIC_CHANNEL_DB',
    '  --file <path>           Import one list file (repeatable)',
    '  --kind <published|operator>  Kind for following --file entries (default operator)',
    '  --source <label>        Source label for the next --file (default basename)',
    '  --published-list <path> Import a published list file',
    '  --operator-list <path>  Import an operator list file',
    '  --no-builtin            Skip the documented registry + SPAM_PUBLIC_HASHTAGS refresh',
    '  --force                 Re-import files even when size/mtime is unchanged',
    '  --stats                 Print database statistics after import',
    '  --json                  Print machine-readable JSON',
  ].join('\n');
}

function parseArgs(argv: string[]): {
  files: CliFile[];
  refreshBuiltin: boolean;
  force: boolean;
  stats: boolean;
  json: boolean;
  db?: string;
} {
  const files: CliFile[] = [];
  let kind: ChannelListKind = 'operator';
  let pendingSource: string | undefined;
  let refreshBuiltin = true;
  let force = false;
  let stats = false;
  let json = false;
  let db: string | undefined;
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === '--help' || arg === '-h') {
      console.log(usage());
      process.exit(0);
    } else if (arg === '--db') {
      db = argv[++i];
    } else if (arg === '--file') {
      const file = argv[++i];
      if (!file) throw new Error('--file requires a path');
      files.push({ file, kind, ...(pendingSource ? { source: pendingSource } : {}) });
      pendingSource = undefined;
    } else if (arg === '--published-list') {
      const file = argv[++i];
      if (!file) throw new Error('--published-list requires a path');
      files.push({ file, kind: 'published' });
    } else if (arg === '--operator-list') {
      const file = argv[++i];
      if (!file) throw new Error('--operator-list requires a path');
      files.push({ file, kind: 'operator' });
    } else if (arg === '--kind') {
      const value = argv[++i];
      if (value !== 'published' && value !== 'operator') throw new Error('--kind must be published or operator');
      kind = value;
    } else if (arg === '--source') {
      pendingSource = argv[++i];
      if (!pendingSource) throw new Error('--source requires a label');
    } else if (arg === '--no-builtin') {
      refreshBuiltin = false;
    } else if (arg === '--force') {
      force = true;
    } else if (arg === '--stats') {
      stats = true;
    } else if (arg === '--json') {
      json = true;
    } else {
      throw new Error(`unknown option: ${arg}`);
    }
  }
  return { files, refreshBuiltin, force, stats, json, ...(db ? { db } : {}) };
}

export function runCli(argv: string[]): number {
  const args = parseArgs(argv);
  const base = loadPublicChannelConfig();
  const config: PublicChannelConfig = args.db ? { ...base, dbPath: args.db } : base;
  const store = PublicChannelStore.open(config);
  const report: Record<string, unknown> = { db: config.dbPath, builtin: [], files: [], refreshErrors: [] };
  let failed = false;
  try {
    if (args.files.length === 0) {
      if (args.refreshBuiltin) {
        const refresh = syncPublicChannelLists(store, config, Date.now());
        report['builtin'] = { imported: refresh.imported, changed: refresh.changed };
        (report['refreshErrors'] as string[]).push(...refresh.errors);
        if (refresh.errors.length > 0) failed = true;
      }
    } else {
      for (const spec of args.files) {
        const label = spec.source ?? spec.file.split(/[\\/]/).pop() ?? 'list';
        try {
          const result = store.syncListFile(spec.kind, label, spec.file, { force: args.force });
          if (result.errors.length > 0) failed = true;
          (report['files'] as unknown[]).push(result);
        } catch (error) {
          failed = true;
          (report['files'] as unknown[]).push({
            file: spec.file, kind: spec.kind, source: `${spec.kind}:file:${label}`, error: error instanceof Error ? error.message : String(error),
          });
        }
      }
      if (args.refreshBuiltin) {
        for (const result of store.refreshBuiltinSources(Date.now())) {
          if (result.errors.length > 0) failed = true;
          (report['builtin'] as unknown[]).push(result);
        }
      }
    }
    if (args.stats || args.json) report['stats'] = store.stats();
    if (args.json) console.log(JSON.stringify(report, null, 2));
    else {
      console.log(`imported into ${config.dbPath}`);
      for (const item of report['files'] as Array<Record<string, unknown>>) {
        if (item['error']) console.log(`  FAILED ${item['file']}: ${item['error']}`);
        else console.log(`  ${item['source']}: entries=${item['entries']} changed=${item['changed']} skipped=${item['skipped'] ?? false}`);
      }
      for (const item of report['builtin'] as Array<Record<string, unknown>>) {
        if (typeof item === 'string') console.log(`  ${item}`);
        else console.log(`  ${item['source']}: entries=${item['entries']} changed=${item['changed']}`);
      }
      const stats = report['stats'] as Record<string, unknown> | undefined;
      if (stats) {
        console.log(`channels=${stats['channels']} sources=${stats['sources']} ` +
          `verified=${stats['verifiedMatches']} negative=${stats['negativeCache']} pending=${stats['pendingLookups']} ` +
          `version=${stats['registryVersion']} dbBytes=${stats['dbBytes']}`);
      }
    }
    return failed ? 1 : 0;
  } finally {
    store.close();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    process.exitCode = runCli(process.argv.slice(2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : error);
    process.exitCode = 1;
  }
}
