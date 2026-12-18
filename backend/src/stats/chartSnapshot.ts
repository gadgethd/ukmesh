import type { QueryResultRow } from 'pg';

// Earlier imports could stamp another policy generation onto the saved payload.
export const CHART_SNAPSHOT_SCHEMA_VERSION = 4;
export const CHART_SNAPSHOT_MAX_BYTES = 2 * 1024 * 1024;
export const CHART_SNAPSHOT_MAX_FUTURE_SKEW_MS = 60_000;

const CHART_SNAPSHOT_SCOPE_PATTERN = /^[a-z0-9][a-z0-9_-]{0,63}$/;

export type ChartSnapshotQuery = <T extends QueryResultRow = QueryResultRow>(
  text: string,
  params?: unknown[],
) => Promise<{ rows: T[] }>;

export type StoredChartSnapshotRow = {
  scope_key: string;
  schema_version: number;
  visibility_generation: string | number;
  generated_at: string | Date;
  payload: unknown;
};

export type ValidChartSnapshot = {
  generatedAtMs: number;
  payload: Record<string, unknown>;
};

export function assertChartSnapshotScope(scope: string): void {
  if (!CHART_SNAPSHOT_SCOPE_PATTERN.test(scope)) {
    throw new Error('chart snapshot scope is invalid');
  }
}

export function validateChartSnapshotPayload(
  payload: unknown,
  expectedScope: string,
  maxAgeMs: number,
  nowMs = Date.now(),
  expectedVisibilityGeneration?: number,
  options: { allowExpired?: boolean } = {},
): ValidChartSnapshot | null {
  if (
    !payload
    || typeof payload !== 'object'
    || Array.isArray(payload)
    || !Number.isFinite(maxAgeMs)
    || maxAgeMs < 1
  ) {
    return null;
  }
  const record = payload as Record<string, unknown>;
  const snapshot = record['snapshot'];
  if (!snapshot || typeof snapshot !== 'object' || Array.isArray(snapshot)) return null;
  const metadata = snapshot as Record<string, unknown>;
  if (metadata['status'] !== 'complete' || metadata['scope'] !== expectedScope) return null;
  if (
    expectedVisibilityGeneration !== undefined
    && (
      !Number.isSafeInteger(expectedVisibilityGeneration)
      || expectedVisibilityGeneration < 1
      || metadata['visibilityGeneration'] !== expectedVisibilityGeneration
    )
  ) {
    return null;
  }
  const generatedAtMs = Date.parse(String(metadata['generatedAt'] ?? ''));
  if (
    !Number.isFinite(generatedAtMs)
    || generatedAtMs > nowMs + CHART_SNAPSHOT_MAX_FUTURE_SKEW_MS
    || (!options.allowExpired && nowMs - generatedAtMs > maxAgeMs)
  ) {
    return null;
  }
  // V4 snapshots written before windowEnd only have a publication time.
  // Validate the explicit window whenever present, including imported snapshots.
  if (metadata['windowEnd'] !== undefined) {
    const end = metadata['windowEnd'];
    if (typeof end !== 'string') return null;
    const endMs = Date.parse(end);
    if (!Number.isFinite(endMs) || endMs > generatedAtMs
      || (!options.allowExpired && nowMs - endMs > maxAgeMs)) return null;
    const hourMs = 3_600_000;
    const startHour = Math.floor(endMs / hourMs) - 24;
    const rows = record['packetsPerHour'];
    if (!Array.isArray(rows) || rows.length !== Math.ceil(endMs / hourMs) - startHour) return null;
    let total = 0;
    for (const [index, row] of rows.entries()) {
      if (typeof row?.hour !== 'string' || Date.parse(row.hour) !== (startHour + index) * hourMs
        || !Number.isSafeInteger(row?.count) || row.count < 0) return null;
      total += row.count;
    }
    const summary = record['summary'] as Record<string, unknown> | null;
    if (!Number.isSafeInteger(total) || summary?.['totalPackets24h'] !== total) return null;
  }
  let encoded: string;
  try {
    encoded = JSON.stringify(record);
  } catch {
    return null;
  }
  if (Buffer.byteLength(encoded, 'utf8') > CHART_SNAPSHOT_MAX_BYTES) return null;
  return { generatedAtMs, payload: record };
}

/** A portable snapshot must identify the same public projection that created it. */
export function validateChartSnapshotImport(
  payload: unknown, scope: string, maxAgeMs: number, visibilityGeneration: number,
  visibilityChangedAtMs: number, nowMs = Date.now(),
): ValidChartSnapshot | null {
  const validated = validateChartSnapshotPayload(payload, scope, maxAgeMs, nowMs, visibilityGeneration);
  if (!validated || !Number.isFinite(visibilityChangedAtMs) || validated.generatedAtMs < visibilityChangedAtMs) return null;
  const metadata = validated.payload['snapshot'] as Record<string, unknown>;
  if (metadata['schemaVersion'] !== CHART_SNAPSHOT_SCHEMA_VERSION || metadata['scopeKind'] !== 'network'
    || Object.hasOwn(validated.payload, 'representation')) return null;
  return validated;
}

export async function loadStoredChartSnapshot(
  query: ChartSnapshotQuery,
  scope: string,
  visibilityGeneration: number,
): Promise<StoredChartSnapshotRow | null> {
  assertChartSnapshotScope(scope);
  if (!Number.isSafeInteger(visibilityGeneration) || visibilityGeneration < 1) {
    throw new Error('chart snapshot visibility generation is invalid');
  }
  const result = await query<StoredChartSnapshotRow>(
    `SELECT scope_key, schema_version, visibility_generation, generated_at, payload
      FROM analytics.stats_chart_snapshot_versions
      WHERE scope_key = $1
        AND schema_version = $2
        AND visibility_generation = $3
      LIMIT 1`,
    [scope, CHART_SNAPSHOT_SCHEMA_VERSION, visibilityGeneration],
  );
  return result.rows[0] ?? null;
}

export async function saveStoredChartSnapshot(
  query: ChartSnapshotQuery,
  scope: string,
  payload: unknown,
  visibilityGeneration: number,
  maxAgeMs: number,
  nowMs = Date.now(),
): Promise<boolean> {
  assertChartSnapshotScope(scope);
  if (!Number.isSafeInteger(visibilityGeneration) || visibilityGeneration < 1) {
    throw new Error('chart snapshot visibility generation is invalid');
  }
  const validated = validateChartSnapshotPayload(
    payload,
    scope,
    maxAgeMs,
    nowMs,
    visibilityGeneration,
  );
  if (!validated) throw new Error('chart snapshot payload is invalid');
  const encoded = JSON.stringify(validated.payload);
  const result = await query<{ scope_key: string }>(
    `INSERT INTO analytics.stats_chart_snapshot_versions
       (scope_key, schema_version, visibility_generation, generated_at, payload, updated_at)
     SELECT $1, $2, $3, $4::timestamptz, $5::jsonb, NOW()
       FROM ops.public_visibility_state
      WHERE singleton = TRUE
        AND generation = $3
     ON CONFLICT (scope_key, schema_version) DO UPDATE SET
       visibility_generation = EXCLUDED.visibility_generation,
       generated_at = EXCLUDED.generated_at,
       payload = EXCLUDED.payload,
       updated_at = NOW()
     WHERE analytics.stats_chart_snapshot_versions.visibility_generation < EXCLUDED.visibility_generation
        OR (
          analytics.stats_chart_snapshot_versions.visibility_generation = EXCLUDED.visibility_generation
          AND analytics.stats_chart_snapshot_versions.generated_at <= EXCLUDED.generated_at
        )
     RETURNING scope_key`,
    [
      scope,
      CHART_SNAPSHOT_SCHEMA_VERSION,
      visibilityGeneration,
      new Date(validated.generatedAtMs).toISOString(),
      encoded,
    ],
  );
  return result.rows.length === 1;
}
