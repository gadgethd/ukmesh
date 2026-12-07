import type { DatabaseQueryFn } from './contracts.js';

export const HOURLY_ROLLUP_KEY = 'network, hour, packet_type, hop_count, route_type, transport_code, region_scope';
export const HOURLY_ROLLUP_PRIVACY_KEY = 'is_private, visibility_ok';

// Agree with ON CONFLICT on column order independence. Inspect the key and the
// privacy columns together so an incomplete/manual schema change fails closed.
export const HOURLY_ROLLUP_LAYOUT_SQL = `(
  SELECT CASE
    WHEN key_columns = '{hop_count,hour,network,packet_type,region_scope,route_type,transport_code}'::text[]
         AND privacy_columns = 0 THEN 'legacy'
    WHEN key_columns = '{hop_count,hour,is_private,network,packet_type,region_scope,route_type,transport_code,visibility_ok}'::text[]
         AND privacy_columns = 3 THEN 'privacy'
    ELSE 'unsupported'
  END
  FROM (
    SELECT ARRAY(
      SELECT a.attname::text
      FROM pg_constraint c
      JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
      WHERE c.conrelid = to_regclass('mesh.packet_hourly_stats') AND c.contype = 'p'
      ORDER BY a.attname::text COLLATE "C"
    ) AS key_columns,
    (SELECT count(*) FROM pg_attribute a
      WHERE a.attrelid = to_regclass('mesh.packet_hourly_stats') AND NOT a.attisdropped
        AND a.attname IN ('is_private', 'visibility_ok', 'visibility_generation')) AS privacy_columns
  ) AS hourly_rollup
)`;

export async function readHourlyRollupLayout(query: DatabaseQueryFn): Promise<'legacy' | 'privacy'> {
  const { rows } = await query<{ layout: string }>(`SELECT ${HOURLY_ROLLUP_LAYOUT_SQL} AS layout`);
  const layout = rows[0]?.layout;
  if (layout !== 'legacy' && layout !== 'privacy') {
    throw new Error('Unsupported primary key or columns on mesh.packet_hourly_stats');
  }
  return layout;
}
