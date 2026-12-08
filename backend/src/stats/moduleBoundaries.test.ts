import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import ts from 'typescript';

test('stats implementations depend on their narrow capabilities instead of entry points', () => {
  for (const file of ['chartQueries.ts', 'chartService.ts', 'statsQueryBudget.ts', 'summaryQueries.ts']) {
    const source = ts.createSourceFile(file, readFileSync(new URL(file, import.meta.url), 'utf8'),
      ts.ScriptTarget.Latest, true);
    for (const statement of source.statements) {
      if (!ts.isImportDeclaration(statement) || statement.importClause?.isTypeOnly) continue;
      const target = (statement.moduleSpecifier as ts.StringLiteral).text;
      assert.doesNotMatch(target, /(?:statsService|statsRepository|db\/runtime|api\/routes)\.js$/,
        file + ' must compose through its injected interface');
    }
  }
});
