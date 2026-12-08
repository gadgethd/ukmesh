import type pg from 'pg';
import type { MigrationFile } from './migrations.js';

// These alternatives apply only to the exact historical files qualified here.
// Already-applied ledger entries are handled by the ordinary migration runner.
const staged = new Map([
  ['143_observer_source_lookup.sql', 'd8618d2b876a290a5e496127a86de1165f15cf97f0f9cc78e71b80b6c5e1e4f4'],
  ['153_node_lookup_heap_locality.sql', '6406d4aeb5d7490b622385eb3c8bb89c73d6dbcf410538d3a99f29758cc7ace5'],
  ['155_index_public_map_candidates.sql', '6786b372c993c3911f1af80c533997f4dc0ed18197994197df1f74c47ac57b03'],
  ['156_index_message_window.sql', '6862bd9df071c45a8d38382ca177ce94f91dcd6cae53e5b7abe3481a2cede391'],
  ['164_index_visible_hop_ranking.sql', '5ec51add2c054a925fa70a8396854530185f36b57c540b62f5eb7aa5024dc22d'],
]);

async function buildIndex(client: pg.PoolClient, table: string, name: string, keys: string, where = '') {
  const [schema, relation] = table.split('.');
  const qualified = schema + '.' + name;
  // Use the server's own index deparser on a zero-row table so a retry
  // validates columns, opclasses, included columns and the partial predicate.
  await client.query('CREATE TEMP TABLE ukmesh_index_shape (LIKE ' + table + ')');
  let expected: string;
  try {
    await client.query('CREATE INDEX ukmesh_expected_index ON ukmesh_index_shape ' + keys + where);
    const shape = await client.query<{ spec: string }>(
      "SELECT split_part(pg_get_indexdef('pg_temp.ukmesh_expected_index'::regclass), ' USING ', 2) AS spec",
    );
    expected = shape.rows[0]!.spec;
  } finally {
    await client.query('DROP TABLE pg_temp.ukmesh_index_shape');
  }

  const inspect = async () => (await client.query<{ valid: boolean; matches: boolean }>(
    `SELECT indisvalid AND indisready AND indislive AS valid,
            indrelid = $2::regclass AND NOT indisunique
              AND split_part(pg_get_indexdef(indexrelid), ' USING ', 2) = $3 AS matches
     FROM pg_index WHERE indexrelid = to_regclass($1)`, [qualified, table, expected],
  )).rows[0];
  const existing = await inspect();
  if (existing && !existing.matches) throw new Error('Conflicting index definition: ' + qualified);
  if (existing?.valid) return;

  const hasTimescale = (await client.query("SELECT to_regclass('timescaledb_information.hypertables') IS NOT NULL AS present")).rows[0]?.present;
  const hypertable = hasTimescale && (await client.query(
    'SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema=$1 AND hypertable_name=$2',
    [schema, relation],
  )).rowCount === 1;
  if (existing) await client.query('DROP INDEX ' + (hypertable ? '' : 'CONCURRENTLY ') + qualified);
  const method = hypertable ? '' : 'CONCURRENTLY ';
  const chunkOption = hypertable ? ' WITH (timescaledb.transaction_per_chunk)' : '';
  await client.query('CREATE INDEX ' + method + name + ' ON ' + table + ' ' + keys + chunkOption + where);
  const built = await inspect();
  if (!built?.valid || !built.matches) throw new Error('Index verification failed: ' + qualified);
}

export async function runOnlineMigration(client: pg.PoolClient, migration: MigrationFile): Promise<boolean> {
  const checksum = staged.get(migration.name);
  if (!checksum) return false;
  if (checksum !== migration.checksumSha256) throw new Error('Unqualified online migration: ' + migration.name);
  const prior = (await client.query<{ lock: string; statement: string }>(
    "SELECT current_setting('lock_timeout') AS lock, current_setting('statement_timeout') AS statement",
  )).rows[0]!;
  try {
    await client.query(`SELECT set_config(name,
      LEAST(COALESCE(NULLIF(setting::int, 0), 60000),
        CASE name WHEN 'lock_timeout' THEN 1000 ELSE 60000 END)::text || 'ms', false)
      FROM pg_settings WHERE name IN ('lock_timeout', 'statement_timeout')`);
    const observerKeys = '(rx_node_id, src_node_id, time DESC) INCLUDE (network)';
    switch (migration.name) {
      case '143_observer_source_lookup.sql':
        await buildIndex(client, 'mesh.packets', 'packets_observer_source_time_idx', observerKeys, ' WHERE src_node_id IS NOT NULL');
        await client.query('ANALYZE core.nodes');
        break;
      case '153_node_lookup_heap_locality.sql':
        // CLUSTER is optional physical maintenance and takes an exclusive lock.
        await client.query('ANALYZE core.nodes');
        break;
      case '155_index_public_map_candidates.sql': {
        await buildIndex(client, 'mesh.packets', 'packets_observer_public_source_idx', observerKeys,
          ' WHERE src_node_id IS NOT NULL AND visibility_ok IS TRUE AND is_private IS NOT TRUE');
        const definition = migration.sql.match(/CREATE FUNCTION core\.node_literal_search_text[\s\S]+?;/)?.[0];
        if (!definition) throw new Error('Missing node search function');
        await client.query(definition.replace('CREATE FUNCTION', 'CREATE OR REPLACE FUNCTION'));
        await buildIndex(client, 'core.nodes', 'nodes_literal_search_idx',
          'USING gin (core.node_literal_search_text(name, node_id, iata) public.gin_trgm_ops)');
        break;
      }
      case '164_index_visible_hop_ranking.sql':
        await buildIndex(client, 'mesh.packets', 'packets_public_hop_rank_idx',
          '(network, hop_count DESC NULLS LAST, time DESC)',
          ' WHERE hop_count IS NOT NULL AND visibility_ok IS TRUE AND is_private IS NOT TRUE');
        break;
      case '156_index_message_window.sql':
        await buildIndex(client, 'mesh.packets', 'idx_packets_message_time', '(network, time DESC)', ' WHERE packet_type = 5');
        break;
    }
    return true;
  } finally {
    await client.query("SELECT set_config('lock_timeout',$1,false), set_config('statement_timeout',$2,false)", [prior.lock, prior.statement]);
  }
}
