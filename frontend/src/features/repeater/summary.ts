export type RepeaterLinkRow = {
  peer_id: string;
  peer_name?: string | null;
  itm_path_loss_db?: number | null;
  recent_count_72h?: number | null;
};

export type RepeaterHistoryRow = {
  src_node_id?: string | null;
  rssi?: number | null;
  snr?: number | null;
  hop_count?: number | null;
};

export type RepeaterSignalSummary = {
  packets: number;
  snrSamples: number;
  rssiSamples: number;
  medianSnrDb: number | null;
  medianRssiDbm: number | null;
  medianHops: number | null;
  p90Hops: number | null;
  maxHops: number | null;
  linkCount: number;
  activeLinks: number;
  medianLossDb: number | null;
  bestLink: { peerId: string; peerName: string | null; lossDb: number } | null;
};

export function quantile(values: readonly number[], q: number): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const position = (sorted.length - 1) * Math.max(0, Math.min(1, q));
  const lower = Math.floor(position);
  const upper = Math.ceil(position);
  const low = sorted[lower]!;
  const high = sorted[upper]!;
  return low + (high - low) * (position - lower);
}

export function median(values: readonly number[]): number | null {
  return quantile(values, 0.5);
}

function finiteValues<T>(rows: readonly T[], read: (row: T) => number | null | undefined): number[] {
  const values: number[] = [];
  for (const row of rows) {
    const value = read(row);
    if (typeof value === 'number' && Number.isFinite(value)) values.push(value);
  }
  return values;
}

/** Summarise the evidence the repeater page already has for one node.
 *
 * Node history mixes receptions with packets the node originated, and the
 * signal fields mean different things in each case. Keep only receptions so
 * the SNR/RSSI figures describe what this repeater heard. */
export function summariseRepeaterSignal(
  links: readonly RepeaterLinkRow[],
  history: readonly RepeaterHistoryRow[],
  nodeId?: string,
): RepeaterSignalSummary {
  const canonical = nodeId?.toUpperCase();
  const heard = canonical
    ? history.filter(row => (row.src_node_id ?? '').toUpperCase() !== canonical)
    : [...history];
  const snr = finiteValues(heard, row => row.snr);
  const rssi = finiteValues(heard, row => row.rssi);
  const hops = finiteValues(heard, row => row.hop_count);
  const losses = finiteValues(links, link => link.itm_path_loss_db);

  let bestLink: RepeaterSignalSummary['bestLink'] = null;
  for (const link of links) {
    if (typeof link.itm_path_loss_db !== 'number' || !Number.isFinite(link.itm_path_loss_db)) continue;
    if (!bestLink || link.itm_path_loss_db < bestLink.lossDb) {
      bestLink = {
        peerId: link.peer_id,
        peerName: link.peer_name ?? null,
        lossDb: link.itm_path_loss_db,
      };
    }
  }

  return {
    packets: heard.length,
    snrSamples: snr.length,
    rssiSamples: rssi.length,
    medianSnrDb: median(snr),
    medianRssiDbm: median(rssi),
    medianHops: median(hops),
    p90Hops: quantile(hops, 0.9),
    maxHops: hops.length > 0 ? Math.max(...hops) : null,
    linkCount: links.length,
    activeLinks: links.filter(link => (link.recent_count_72h ?? 0) >= 10).length,
    medianLossDb: median(losses),
    bestLink,
  };
}
