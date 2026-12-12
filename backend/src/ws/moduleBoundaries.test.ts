import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

test('WebSocket capabilities compose through the public server', () => {
  for (const file of ['socketAdmission.ts', 'initialSnapshot.ts', 'clientScope.ts', 'packetReplaySession.ts']) {
    const source = readFileSync(new URL(file, import.meta.url), 'utf8');
    assert.doesNotMatch(source, /\b(?:from\s+|import\s*\(\s*)['"]\.\.?\/[^'"]*server\.js['"]/,
      file + ' must not import a server entry point');
  }
});
