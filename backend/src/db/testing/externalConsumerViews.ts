import assert from 'node:assert/strict';
import type pg from 'pg';

const compatibilityViews = [
  ['packet_visibility_materialization_state', 'ops.packet_visibility_materialization_state'],
  ['private_node_prefixes', 'core.private_node_prefixes'],
  ['nodes', 'core.nodes'],
  ['node_links', 'core.node_links'],
  ['node_status_samples', 'core.node_status_samples'],
  ['observers', 'core.observers'],
] as const;

export async function verifyExternalConsumerViews(pool: pg.Pool) {
  for (const [viewName, target] of compatibilityViews) {
    const relation = await pool.query<{ table_type: string }>(`
      SELECT table_type FROM information_schema.tables
       WHERE table_schema = 'public' AND table_name = $1
    `, [viewName]);
    assert.equal(relation.rows[0]?.table_type, 'VIEW', `public.${viewName} must remain a view`);
    await pool.query(`SELECT * FROM public."${viewName}" LIMIT 0`);
    const definition = await pool.query<{ definition: string }>(`
      SELECT pg_get_viewdef('public.${viewName}'::regclass, true) AS definition
    `);
    assert.match(definition.rows[0]!.definition, new RegExp(target.split('.')[1]!),
      `public.${viewName} must still select from ${target}`);
  }
}
