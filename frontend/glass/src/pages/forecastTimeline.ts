import { TROPO_TIERS, formatValid, stalenessHours, type TropoIndex, type TropoStep } from './tropoModel.js';

export type Timeline = {
  data: TropoIndex;
  step: TropoStep;
  deliberate: boolean;
  playing: boolean;
  notice: string;
};

export const PLAY_INTERVAL_MS = Math.round(1400 / 1.5);
const validTime = (step: TropoStep) => Date.parse(step.valid);
const remaining = (data: TropoIndex, now: number) => data.steps.find(step => validTime(step) >= now);

/** Start at the next frame, or the end of an expired run for review. */
export function startTimeline(data: TropoIndex, now: number): Timeline {
  return {
    data, step: remaining(data, now) ?? data.steps[data.steps.length - 1],
    deliberate: false, playing: false, notice: '',
  };
}

export function validRun(data: TropoIndex): boolean {
  if (!data?.bounds || !Array.isArray(data.steps) || !data.steps.length
    || typeof data.model !== 'string' || typeof data.cycle !== 'string'
    || !Number.isFinite(Date.parse(data.run)) || !Number.isFinite(Date.parse(data.generated_at))) return false;
  const { north, south, east, west } = data.bounds;
  return [north, south, east, west].every(Number.isFinite) && north > south && east > west
    && data.steps.every((step, i) => step && Number.isFinite(validTime(step))
      && (!i || validTime(step) > validTime(data.steps[i - 1]))
      && Number.isFinite(step.max_index) && step.max_index >= 0 && step.max_index <= 150
      && typeof step.file === 'string' && /^[\w-]+(?:\/[\w-]+)*\.png$/.test(step.file));
}

/** A corrected publication can keep the GFS cycle but replace every frame. */
export function comparePublication(incoming: TropoIndex, current: TropoIndex) {
  return Date.parse(incoming.run) - Date.parse(current.run)
    || Date.parse(incoming.generated_at) - Date.parse(current.generated_at);
}

/** Runs overlap in UTC, not by array position. An exact tie keeps the earlier time. */
export function selectFrame(view: Timeline, requested: TropoStep): Timeline {
  const time = validTime(requested);
  const distance = (step: TropoStep) => Math.abs(validTime(step) - time);
  const step = view.data.steps.includes(requested) ? requested
    : view.data.steps.reduce((best, candidate) => distance(candidate) < distance(best) ? candidate : best);
  const notice = validTime(step) === time ? ''
    : 'The updated forecast no longer includes ' + formatValid(requested.valid) + '. Showing ' + formatValid(step.valid) + '.';
  return { ...view, step, deliberate: true, playing: false, notice };
}

/** Reconcile against the latest interaction, even when the request started before it. */
export function replaceRun(view: Timeline, data: TropoIndex, now: number): Timeline {
  if (!validRun(data) || comparePublication(data, view.data) <= 0) return view;
  const fresh = startTimeline(data, now);
  if (!view.deliberate) return fresh;
  const updated = selectFrame(fresh, view.step);
  const playing = view.playing && !updated.notice && updated.step !== data.steps[data.steps.length - 1];
  return { ...updated, playing };
}

export function forecastSummary(data: TropoIndex, now: number) {
  // Ordered steps and a strict comparison make ties deterministic.
  let runPeak = data.steps[0];
  let nextPeak: TropoStep | undefined;
  for (const step of data.steps) {
    if (step.max_index > runPeak.max_index) runPeak = step;
    if (validTime(step) >= now && (!nextPeak || step.max_index > nextPeak.max_index)) nextPeak = step;
  }
  const ceiling = TROPO_TIERS.find(tier => tier.min > runPeak.max_index)?.min ?? 150;
  return {
    runPeak, nextPeak, ceiling, expired: !nextPeak, stale: stalenessHours(data.generated_at, now) > 12,
  };
}

export function togglePlayback(view: Timeline, now: number): Timeline {
  if (view.playing) return { ...view, playing: false };
  const { data, step } = view;
  const first = remaining(data, now);
  // Only an explicit replay from the final frame starts the entire run again.
  const start = step === data.steps[data.steps.length - 1] ? data.steps[0]
    : first && validTime(step) < validTime(first) ? first : step;
  return { ...selectFrame(view, start), playing: start !== data.steps[data.steps.length - 1] };
}

export function advanceFrame(view: Timeline): Timeline {
  if (!view.playing) return view;
  const { data, step } = view;
  const index = data.steps.indexOf(step) + 1;
  return { ...view, step: data.steps[index] ?? step, playing: index < data.steps.length - 1 };
}
