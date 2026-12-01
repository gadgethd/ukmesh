import { undirectedLinkKey } from '../path-shared/priorKeys.js';
import type { LinkMetrics } from './types.js';

type Numeric = number | string;
export type LinkMetricRow = {
  node_a_id: string;
  node_b_id: string;
  observed_count: Numeric | null;
  multibyte_observed_count: Numeric | null;
  itm_path_loss_db: Numeric | null;
  itm_viable: boolean | null;
  count_a_to_b: Numeric | null;
  count_b_to_a: Numeric | null;
  neighbor_report_count?: Numeric;
  neighbor_best_snr_db?: Numeric | null;
};

type EdgePage = {
  values: Float64Array;
  flags: Uint8Array;
  neighborCounts?: Float64Array;
  neighborSnr?: Float64Array;
};
const PAGE_SIZE = 4096;

/** Read-only graph snapshot. IDs are interned once; edge values use packed
 * numeric columns rather than retaining two long IDs and an object per edge.
 * Lookup returns the same fields, nulls and directional counts as the old Map.
 */
export class LinkMetricsIndex {
  private readonly ids = new Map<string, number>();
  private readonly positions = new Map<number | string, number>();
  private readonly legacy = new Map<string, LinkMetrics>();
  private readonly pages: EdgePage[] = [];
  private length = 0;
  private readonly pageSize: number;

  constructor(rows: readonly LinkMetricRow[]) {
    this.pageSize = Math.min(rows.length || PAGE_SIZE, PAGE_SIZE);
    this.append(rows);
  }

  /** Only publish the index after the final fetch has completed. */
  static async fromBatches(batches: AsyncIterable<readonly LinkMetricRow[]>): Promise<LinkMetricsIndex> {
    const index = new LinkMetricsIndex([]);
    for await (const rows of batches) index.append(rows);
    return index;
  }

  private idIndex(id: string) {
    let index = this.ids.get(id);
    if (index === undefined) { index = this.ids.size; this.ids.set(id, index); }
    return index;
  }

  private append(rows: readonly LinkMetricRow[]) {
    for (const row of rows) {
      const index = this.length++;
      const slot = index % this.pageSize;
      if (slot === 0) this.pages.push({ values: new Float64Array(this.pageSize * 5), flags: new Uint8Array(this.pageSize) });
      const page = this.pages[Math.floor(index / this.pageSize)]!;
      const offset = slot * 5;
      page.values[offset] = Number(row.observed_count ?? 0);
      page.values[offset + 1] = Number(row.multibyte_observed_count ?? 0);
      page.values[offset + 2] = Number(row.itm_path_loss_db ?? 0);
      page.values[offset + 3] = Number(row.count_a_to_b ?? 0);
      page.values[offset + 4] = Number(row.count_b_to_a ?? 0);
      page.flags[slot] = (row.itm_path_loss_db == null ? 1 : 0)
        | (row.count_a_to_b == null ? 2 : 0) | (row.count_b_to_a == null ? 4 : 0)
        | (row.itm_viable === true ? 8 : row.itm_viable === false ? 16 : 0)
        | (row.neighbor_report_count !== undefined ? 32 : 0)
        | (row.neighbor_best_snr_db !== undefined ? 64 : 0)
        | (row.neighbor_best_snr_db === null ? 128 : 0);
      if (row.neighbor_report_count !== undefined) {
        (page.neighborCounts ??= new Float64Array(this.pageSize))[slot] = Number(row.neighbor_report_count);
      }
      if (row.neighbor_best_snr_db !== undefined) {
        (page.neighborSnr ??= new Float64Array(this.pageSize))[slot] = Number(row.neighbor_best_snr_db ?? 0);
      }
      if (row.node_a_id.includes(':') || row.node_b_id.includes(':')) {
        // Preserve the old string-key behaviour for nonstandard legacy IDs.
        this.legacy.set(undirectedLinkKey(row.node_a_id, row.node_b_id), this.metricsAt(index));
      } else {
        this.positions.set(this.pairKey(this.idIndex(row.node_a_id), this.idIndex(row.node_b_id)), index);
      }
    }
  }

  get size(): number { return this.positions.size + this.legacy.size; }

  private pairKey(a: number, b: number): number | string {
    const low = Math.min(a, b), high = Math.max(a, b);
    // Triangular indexing stays stable as the streamed ID dictionary grows.
    const key = high * (high + 1) / 2 + low;
    return Number.isSafeInteger(key) ? key : `${low}:${high}`;
  }

  get(key: string): LinkMetrics | undefined {
    const separator = key.indexOf(':');
    if (separator < 0) return undefined;
    if (separator !== key.lastIndexOf(':')) return this.legacy.get(key);
    const first = key.slice(0, separator), second = key.slice(separator + 1);
    // Match Map.get exactly: callers use the lexically ordered string key.
    if (first > second) return undefined;
    const a = this.ids.get(first), b = this.ids.get(second);
    if (a === undefined || b === undefined) return undefined;
    const index = this.positions.get(this.pairKey(a, b));
    return index === undefined ? undefined : this.metricsAt(index);
  }

  private metricsAt(index: number): LinkMetrics {
    const page = this.pages[Math.floor(index / this.pageSize)]!;
    const slot = index % this.pageSize;
    const offset = slot * 5, flags = page.flags[slot]!;
    const metrics: LinkMetrics = {
      observed_count: page.values[offset]!, multibyte_observed_count: page.values[offset + 1]!,
      itm_path_loss_db: flags & 1 ? null : page.values[offset + 2]!,
      itm_viable: flags & 8 ? true : flags & 16 ? false : null,
      count_a_to_b: flags & 2 ? null : page.values[offset + 3]!,
      count_b_to_a: flags & 4 ? null : page.values[offset + 4]!,
    };
    if (flags & 32) metrics.neighbor_report_count = page.neighborCounts![slot]!;
    if (flags & 64) metrics.neighbor_best_snr_db = flags & 128 ? null : page.neighborSnr![slot]!;
    return metrics;
  }

  /** Cache accounting walks the actual retained backing stores, not an
   * expanded logical Map which would allocate objects just to weigh them. */
  retainedReferences(): readonly object[] {
    return [this.ids, this.positions, this.legacy, this.pages];
  }
}
