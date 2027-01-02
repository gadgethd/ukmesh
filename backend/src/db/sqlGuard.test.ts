import assert from 'node:assert/strict';
import test from 'node:test';
import { loadMigrationFiles } from './migrations.js';

// Trigger DDL grammar (`AFTER UPDATE ON <table>`, `UPDATE OF <column>`) puts a
// keyword where a DML target would sit; these are never table names.
const TARGET_QUALIFIER = /^(?:public|core|mesh|analytics|archive|ops|pg_catalog|information_schema|timescaledb_information|timescaledb_experimental|_timescaledb|unnest|pg_|(?:new|old)_[a-z0-9_]+$|node_identity_nodes$|LATERAL$|SET$|NEW$|OLD$|ON$|OF$)/i;
const DML_TARGET = /\b(?:FROM|JOIN|INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(?!ROW\s*\()(?!OR\b)([a-z_][a-z0-9_]*)/gi;

function unqualifiedTargets(sql: string): string[] {
  const body = sql
    .replace(/--[^\n]*/g, '')
    .replace(/'([^']|'')*'/g, "''")
    .replace(/\bFOR\s+UPDATE\s+SKIP\s+LOCKED\b/gi, '')
    // DISTINCT FROM compares two values, including NULLs.
    .replace(/\bIS\s+(?:NOT\s+)?DISTINCT\s+FROM\b/gi, ' = ')
    // EXTRACT's FROM separates its field and value; it introduces no relation.
    .replace(/\bEXTRACT\s*\(\s*[a-z_]+\s+FROM\b/gi, 'EXTRACT(');
  const ctes = new Set(
    [...body.matchAll(/(?:\bWITH\b|,)\s*([a-z_][a-z0-9_]*)\s+AS\s+(?:MATERIALIZED\s+)?\(/gi)].map((match) => match[1]),
  );
  // A statement trigger exposes its transition rows as a local relation.
  const transitionTables = new Set([...body.matchAll(/\b(?:OLD|NEW)\s+TABLE\s+(?:AS\s+)?([a-z_][a-z0-9_]*)/gi)]
    .map(match => match[1]?.toLowerCase()));
  const found: string[] = [];
  for (const match of body.matchAll(DML_TARGET)) {
    const target = match[1];
    if (target === 'packet_store' && body[match.index + match[0].length] === '.') continue;
    if (!target || TARGET_QUALIFIER.test(target) || ctes.has(target) || transitionTables.has(target.toLowerCase())) continue;
    found.push(target);
  }
  return found;
}

test('packet storage requires a schema separator and accepts row locking', () => {
  assert.deepEqual(unqualifiedTargets('SELECT * FROM packet_store.nodes FOR UPDATE SKIP LOCKED'), []);
  assert.deepEqual(unqualifiedTargets('SELECT * FROM packet_store JOIN packet_store_old USING (id)'),
    ['packet_store','packet_store_old']);
});

test('SQL qualification guard distinguishes extraction values from relation targets', () => {
  assert.deepEqual(unqualifiedTargets('SELECT EXTRACT(year FROM retention), EXTRACT(month FROM retention) FROM ops.policy'), []);
  assert.deepEqual(unqualifiedTargets('SELECT EXTRACT(year FROM retention) FROM policy JOIN other ON true'), ['policy', 'other']);
});

test('SQL qualification guard distinguishes comparisons from relation targets', () => {
  assert.deepEqual(unqualifiedTargets('SELECT a IS DISTINCT FROM b, x IS NOT DISTINCT FROM y FROM core.nodes'), []);
  assert.deepEqual(unqualifiedTargets('SELECT a IS DISTINCT FROM b FROM policy'), ['policy']);
});

test('SQL qualification guard recognizes declared trigger transition rows', () => {
  assert.deepEqual(unqualifiedTargets('REFERENCING OLD TABLE AS removed_rows; SELECT a FROM removed_rows JOIN actual_table ON true'), ['actual_table']);
});

test('new migrations after 071 use qualified target tables', () => {
  const migrations = loadMigrationFiles()
    .filter((migration) => Number.parseInt(migration.name.slice(0, 3), 10) >= 71);
  assert.ok(migrations.length > 0, 'expected 071+ migrations');

  for (const migration of migrations) {
    assert.deepEqual(
      unqualifiedTargets(migration.sql),
      [],
      `${migration.name} contains an unqualified DML target`,
    );
  }
});
