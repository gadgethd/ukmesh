import { openSync, readSync, closeSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { StringDecoder } from 'node:string_decoder';
import { PUBLIC_CHANNELS } from '../mqtt/channelRegistry.js';

// ---------------------------------------------------------------------------
// Parsing and normalization for documented public-channel lists.
//
// Supported formats (auto-detected per file/line):
//   - hashtag lines:            #ukmesh
//   - two-column text:          #ukmesh,<secret> or name<TAB><secret>
//   - CSV with header:          name,secret  (or hashtag,secret / label,key)
//   - JSON Lines objects:       {"name":"#ukmesh"} or {"name":"Public","secret":"<32 hex>"}
//
// A hashtag's channel secret is derived exactly as MeshCore's documented
// public hashtag channels: first 16 bytes of SHA-256(utf8 hashtag).
// ---------------------------------------------------------------------------

export type ChannelListKind = 'published' | 'operator';

export interface RawListEntry {
  name: string;
  secretHex?: string;
}

export interface NormalizedChannelEntry {
  kind: ChannelListKind;
  name: string;
  secret: Buffer;
  secretHex: string;
  /** SHA-256(secret), used as the stable key identity for cache rows. */
  fingerprint: Buffer;
  /** First byte of SHA-256(secret), the 1-byte wire channel hash. */
  channelHash: number;
  hashtag: boolean;
}

export class ChannelListParseError extends Error {
  constructor(readonly line: number, message: string) {
    super(`line ${line}: ${message}`);
    this.name = 'ChannelListParseError';
  }
}

const HASHTAG_RE = /^#[\p{L}\p{N}_-]{1,48}$/u;
const SECRET_HEX_RE = /^[0-9a-fA-F]{32}$/;

/** First 16 bytes of SHA-256 over the exact (case-sensitive) hashtag. */
export function deriveHashtagSecret(hashtag: string): Buffer {
  return createHash('sha256').update(hashtag, 'utf8').digest().subarray(0, 16);
}

export function fingerprintForSecret(secret: Buffer): Buffer {
  return createHash('sha256').update(secret).digest();
}

export function normalizeChannelEntry(entry: RawListEntry, kind: ChannelListKind): NormalizedChannelEntry {
  const name = (entry.name ?? '').trim();
  if (!name) throw new Error('missing channel name');
  if (name.length > 64) throw new Error('channel name too long');
  if (/[\u0000-\u001f\u007f]/.test(name)) throw new Error('channel name contains control characters');

  const hashtag = HASHTAG_RE.test(name);
  let secret: Buffer;
  if (entry.secretHex != null && entry.secretHex.trim() !== '') {
    const hex = entry.secretHex.trim();
    if (!SECRET_HEX_RE.test(hex)) throw new Error('secret must be 32 hex characters');
    secret = Buffer.from(hex, 'hex');
  } else if (hashtag) {
    secret = deriveHashtagSecret(name);
  } else {
    throw new Error('explicit-key channel needs a 32-hex secret');
  }
  const fingerprint = fingerprintForSecret(secret);
  return {
    kind,
    name,
    secret,
    secretHex: secret.toString('hex'),
    fingerprint,
    channelHash: fingerprint[0]!,
    hashtag,
  };
}

export function parseLegacyHashtags(value: string): RawListEntry[] {
  return value
    .split(',')
    .map((part) => part.trim())
    .filter((part) => HASHTAG_RE.test(part))
    .map((name) => ({ name }));
}

/** The committed documented public channel list, read without modifying it. */
export function publishedRegistryEntries(): RawListEntry[] {
  // Read-only snapshot of the documented public channels. The independent
  // Spam Watch database never writes back to the website registry.
  return PUBLIC_CHANNELS.map(({ name, secret }) => ({ name, secretHex: secret }));
}

function splitCsvLine(line: string): string[] {
  const rows: string[] = [];
  let current = '';
  let quoted = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i]!;
    if (quoted) {
      if (ch === '"') {
        if (line[i + 1] === '"') { current += '"'; i++; }
        else quoted = false;
      } else current += ch;
    } else if (ch === '"') quoted = true;
    else if (ch === ',') { rows.push(current.trim()); current = ''; }
    else current += ch;
  }
  rows.push(current.trim());
  return rows;
}

function isComment(line: string): boolean {
  const trimmed = line.trim();
  return trimmed === ''
    || trimmed.startsWith('//')
    || trimmed.startsWith(';')
    || trimmed.startsWith('# '); // '#tag' is data; '# comment' is a comment
}

function parseJsonEntry(value: unknown): RawListEntry {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('JSON entry must be an object');
  const row = value as Record<string, unknown>;
  const rawName = row['name'] ?? row['hashtag'] ?? row['label'] ?? row['channel'];
  if (typeof rawName !== 'string') throw new Error('JSON entry needs a name/hashtag field');
  const rawSecret = row['secret'] ?? row['key'] ?? row['secretHex'];
  if (rawSecret != null && typeof rawSecret !== 'string') throw new Error('JSON secret must be a string');
  return { name: rawName, ...(rawSecret ? { secretHex: rawSecret } : {}) };
}

function entriesFromJson(parsed: unknown): RawListEntry[] {
  if (Array.isArray(parsed)) return parsed.map(parseJsonEntry);
  if (parsed && typeof parsed === 'object' && Array.isArray((parsed as Record<string, unknown>)['channels'])) {
    return (parsed as { channels: unknown[] }).channels.map(parseJsonEntry);
  }
  return [parseJsonEntry(parsed)];
}

function parseTwoColumn(parts: string[]): RawListEntry | null {
  if (parts.length === 1) {
    const only = parts[0]!.trim();
    return HASHTAG_RE.test(only) ? { name: only } : null;
  }
  if (parts.length !== 2) return null;
  const name = parts[0]!.trim();
  const secret = parts[1]!.trim();
  return name && secret ? { name, secretHex: secret } : null;
}

/**
 * Parse an iterable of list lines. Throws ChannelListParseError for invalid
 * data lines; callers may collect per-line errors if they want partial import.
 */
export function* parseChannelListLines(lines: Iterable<string>): Generator<RawListEntry> {
  let mode: 'unknown' | 'jsonl' | 'jsonarray' | 'csv' | 'text' = 'unknown';
  let csvName = 0;
  let csvSecret = 1;
  let lineNumber = 0;
  let arrayLines: string[] | null = null;
  let arrayStartLine = 0;
  for (const rawLine of lines) {
    lineNumber += 1;
    if (isComment(rawLine)) continue;
    const line = rawLine.trim();
    if (mode === 'unknown') {
      if (line.startsWith('{')) mode = 'jsonl';
      else if (line.startsWith('[')) {
        mode = 'jsonarray';
        arrayLines = [];
        arrayStartLine = lineNumber;
      } else if (line.includes(',') && /"?(?:name|hashtag|label)"?\s*,/i.test(line)
        && /"?(?:secret|key|secrethex)"?/i.test(line)) {
        mode = 'csv';
        const header = splitCsvLine(line).map((part) => part.toLowerCase());
        const nameIdx = header.findIndex((part) => ['name', 'hashtag', 'label'].includes(part));
        const secretIdx = header.findIndex((part) => ['secret', 'key', 'secrethex'].includes(part));
        if (nameIdx < 0 || secretIdx < 0) throw new ChannelListParseError(lineNumber, 'CSV header needs name and secret columns');
        csvName = nameIdx;
        csvSecret = secretIdx;
        continue;
      } else mode = 'text';
    }
    try {
      if (mode === 'jsonl') {
        for (const entry of entriesFromJson(JSON.parse(line))) yield entry;
      } else if (mode === 'jsonarray') {
        arrayLines!.push(line);
        try {
          const parsed: unknown = JSON.parse(arrayLines!.join('\n'));
          for (const entry of entriesFromJson(parsed)) yield entry;
          arrayLines = null;
          mode = 'unknown';
        } catch (error) {
          if (error instanceof SyntaxError) continue;
          throw error;
        }
      } else if (mode === 'csv') {
        const cells = splitCsvLine(line);
        const name = cells[csvName]?.trim() ?? '';
        const secret = cells[csvSecret]?.trim() ?? '';
        if (!name) throw new Error('missing channel name');
        yield secret ? { name, secretHex: secret } : { name };
      } else {
        let parts: string[];
        if (line.includes('\t')) parts = line.split('\t');
        else if (line.includes(',')) parts = splitCsvLine(line);
        else parts = line.split(/\s+/);
        const entry = parseTwoColumn(parts);
        if (!entry) throw new Error('unrecognised list line');
        yield entry;
      }
    } catch (error) {
      if (error instanceof ChannelListParseError) throw error;
      throw new ChannelListParseError(lineNumber, error instanceof Error ? error.message : String(error));
    }
  }
  if (arrayLines !== null) {
    throw new ChannelListParseError(arrayStartLine, 'unterminated JSON array list');
  }
}

/** Stream lines from a file without loading the whole list into memory. */
export function* readChannelListLines(filePath: string): Generator<string> {
  const fd = openSync(filePath, 'r');
  const decoder = new StringDecoder('utf8');
  const buffer = Buffer.allocUnsafe(64 * 1024);
  let carry = '';
  try {
    while (true) {
      const read = readSync(fd, buffer, 0, buffer.length, null);
      if (read <= 0) break;
      const chunk = carry + decoder.write(buffer.subarray(0, read));
      const lines = chunk.split('\n');
      carry = lines.pop() ?? '';
      for (const line of lines) yield line.endsWith('\r') ? line.slice(0, -1) : line;
    }
    carry += decoder.end();
    if (carry.length > 0) yield carry.endsWith('\r') ? carry.slice(0, -1) : carry;
  } finally {
    closeSync(fd);
  }
}

/** Iterate raw entries, collecting bounded per-line errors instead of aborting. */
export function normalizeChannelEntries(
  entries: Iterable<RawListEntry>,
  kind: ChannelListKind,
  errors?: ChannelListParseError[],
  maxErrors = 20,
): Generator<NormalizedChannelEntry> {
  return (function* () {
    for (const entry of entries) {
      try {
        yield normalizeChannelEntry(entry, kind);
      } catch (error) {
        if (errors && errors.length < maxErrors) {
          errors.push(error instanceof ChannelListParseError
            ? error
            : new ChannelListParseError(0, error instanceof Error ? error.message : String(error)));
        }
      }
    }
  })();
}
