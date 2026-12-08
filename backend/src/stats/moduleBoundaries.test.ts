import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

test('stats implementations depend on their narrow capabilities instead of entry points', () => {
  for (const file of ['chartQueries.ts', 'chartService.ts', 'statsQueryBudget.ts', 'summaryQueries.ts']) {
    const runtimeCode = readFileSync(new URL(file, import.meta.url), 'utf8')
      .replace(/^import\s+type\s+[^;]+;/gm, '');
    const forbidden = runtimeCode.match(/\b(?:from\s+|import\s*\(\s*)['"][^'"]*(?:statsService|statsRepository|db\/runtime|api\/routes)\.js['"]/g);
    assert.equal(forbidden, null, file + ' must compose through its injected interface');
  }
});
