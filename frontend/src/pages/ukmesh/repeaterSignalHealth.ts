/**
 * Signal and path health for a single repeater, derived only from packets already
 * on the page (the 24 h history the repeater page loads).
 *
 * Everything here is an observation: RSSI/SNR are measured by whichever observer
 * heard the packet (the last hop into that receiver), and hop counts are what the
 * packet itself carried. Nothing in this module predicts coverage.
 */

export interface SignalSample {
  rssi?: number | null;
  snr?: number | null;
  hop_count?: number | null;
}

export type SignalBand = 'strong' | 'workable' | 'marginal' | 'unknown';

export interface SignalHealth {
  samples: number;
  /** How many samples carried a usable SNR / RSSI / hop count. */
  snrSamples: number;
  rssiSamples: number;
  hopSamples: number;
  rssiMedian: number | null;
  /** 10th percentile — the weak tail, where links start failing. */
  rssiP10: number | null;
  snrMedian: number | null;
  snrP10: number | null;
  hopMedian: number | null;
  hopP90: number | null;
  hopMax: number | null;
  /** Share of SNR samples at or above 0 dB, i.e. comfortably above the noise. */
  strongShare: number | null;
  band: SignalBand;
}

const STRONG_SNR_DB = 5;
const WORKABLE_SNR_DB = -5;

function isNumber(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value);
}

function percentile(values: number[], fraction: number): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  if (sorted.length === 1) return sorted[0]!;
  const position = (sorted.length - 1) * fraction;
  const lower = Math.floor(position);
  const upper = Math.ceil(position);
  if (lower === upper) return sorted[lower]!;
  const weight = position - lower;
  return sorted[lower]! + (sorted[upper]! - sorted[lower]!) * weight;
}

function median(values: number[]): number | null {
  return percentile(values, 0.5);
}

export function signalBand(snrMedian: number | null): SignalBand {
  if (snrMedian === null) return 'unknown';
  if (snrMedian >= STRONG_SNR_DB) return 'strong';
  if (snrMedian >= WORKABLE_SNR_DB) return 'workable';
  return 'marginal';
}

export const SIGNAL_BAND_LABEL: Record<SignalBand, string> = {
  strong: 'Strong',
  workable: 'Workable',
  marginal: 'Marginal',
  unknown: 'Not enough data',
};

export function summarizeSignalHealth(samples: readonly SignalSample[]): SignalHealth {
  const snr: number[] = [];
  const rssi: number[] = [];
  const hops: number[] = [];
  for (const sample of samples) {
    if (isNumber(sample.snr)) snr.push(sample.snr);
    if (isNumber(sample.rssi)) rssi.push(sample.rssi);
    if (isNumber(sample.hop_count)) hops.push(sample.hop_count);
  }
  const snrMedian = median(snr);
  const strong = snr.filter(value => value > 0).length;
  return {
    samples: samples.length,
    snrSamples: snr.length,
    rssiSamples: rssi.length,
    hopSamples: hops.length,
    rssiMedian: median(rssi),
    rssiP10: percentile(rssi, 0.1),
    snrMedian,
    snrP10: percentile(snr, 0.1),
    hopMedian: median(hops),
    hopP90: percentile(hops, 0.9),
    hopMax: hops.length ? Math.max(...hops) : null,
    strongShare: snr.length ? strong / snr.length : null,
    band: signalBand(snrMedian),
  };
}

/** One-line verdict for the panel header. */
export function describeSignalHealth(health: SignalHealth): string {
  if (health.band === 'unknown') return 'Not enough packets in the last 24 hours to judge this link.';
  const snr = health.snrMedian === null ? 'no SNR' : `median SNR ${health.snrMedian.toFixed(1)} dB`;
  const hops = health.hopMedian === null ? 'no hop data'
    : `median ${formatHops(health.hopMedian)} hop${health.hopMedian === 1 ? '' : 's'}`;
  return `${SIGNAL_BAND_LABEL[health.band]} — ${snr}, ${hops}.`;
}

export function formatHops(value: number): string {
  return Number.isInteger(value) ? String(value) : value.toFixed(1);
}

export interface LinkSample {
  itm_path_loss_db?: number | null;
  recent_count_72h?: number | null;
}

export interface LinkHealth {
  total: number;
  active72h: number;
  /** Median predicted (ITM) path loss across confirmed links, in dB. */
  medianLossDb: number | null;
  /** Lowest predicted loss — the easiest confirmed path, not a measured signal. */
  bestLossDb: number | null;
}

export function summarizeLinks(links: readonly LinkSample[]): LinkHealth {
  const losses: number[] = [];
  let active = 0;
  for (const link of links) {
    if (isNumber(link.itm_path_loss_db)) losses.push(link.itm_path_loss_db);
    if (isNumber(link.recent_count_72h) && link.recent_count_72h > 0) active += 1;
  }
  return {
    total: links.length,
    active72h: active,
    medianLossDb: median(losses),
    bestLossDb: losses.length ? Math.min(...losses) : null,
  };
}
