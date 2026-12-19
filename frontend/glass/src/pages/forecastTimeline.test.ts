import assert from 'node:assert/strict';
import test from 'node:test';
import bundled from './ukmesh/weather/index.json';
import {
  type LandForecast, validRun, PLAY_INTERVAL_MS, advanceFrame, forecastSummary, replaceRun, selectFrame, startTimeline, togglePlayback,
} from './forecastTimeline.js';

const time = (hour: number) => Date.UTC(2026, 11, 17, hour);
const utc = (hour: number) => new Date(time(hour)).toISOString();

function run(start: number, peaks: number[]): LandForecast {
  return {
    run: utc(start), generated_at: utc(start + 5), cycle: start + 'Z', model: 'test',
    index_scope: 'GBR-land', land_cells: 535,
    width: 20, height: 20, bounds: { north: 62, south: 49, west: -12, east: 5 },
    source: 'test', attribution: 'test',
    steps: peaks.map((max_index, i) => ({
      index: i, forecast_hour: i * 3, valid: utc(start + i * 3), max_index, file: 'run/step-' + i + '.png',
      peak_duct: 0, pct_strong: 0, pct_ducting: 0, peak: { lat: 55, lon: -2 },
    })),
  };
}

test('a newer model preserves a chosen UTC instant even when its position and index change', () => {
  const original = run(12, Array(41).fill(7));
  const newer = run(18, Array(41).fill(11));
  const now = Date.parse('2026-12-18T17:42:00Z');
  const start = startTimeline(original, now);
  const selected = selectFrame(start, original.steps[20]); // Sunday 00:00
  newer.steps[18].valid = '2026-12-20T00:00:00+00:00';
  const updated = replaceRun(selected, newer, now);
  assert.equal(updated.step, newer.steps[18]);
  assert.equal(updated.step.max_index, 11);
  assert.equal(updated.notice, '');
  assert.equal(replaceRun(start, newer, now).step, newer.steps[8]); // Untouched, so follow the clock.
});

test('an unavailable chosen time moves to the nearest frame with one announcement and pauses playback', () => {
  const original = run(12, [4, 7, 9, 11, 12]);
  const playing = togglePlayback(startTimeline(original, time(12)), time(12));
  const newer = run(18, [5, 10, 20]);
  const updated = replaceRun(playing, newer, time(22));
  assert.equal(updated.step, newer.steps[0]);
  assert.match(updated.notice, /12:00 UTC.*18:00 UTC/);
  assert.equal(updated.playing, false);
  assert.equal(replaceRun(updated, newer, time(23)), updated);
  assert.equal(selectFrame(updated, newer.steps[1]).notice, '');
  const gap = run(15, [7, 8, 9]);
  gap.steps.splice(1, 1);
  assert.equal(replaceRun(selectFrame(playing, original.steps[2]), gap, time(22)).step, gap.steps[0]);
});

test('a corrected publication of the same cycle updates values at the selected UTC time without rewinding', () => {
  const original = run(12, [7, 9, 11]);
  const corrected = { ...run(12, [17, 19, 21]), generated_at: utc(18) };
  const playing = advanceFrame(togglePlayback(startTimeline(original, time(12)), time(12)));
  const updated = replaceRun(playing, corrected, time(18));
  assert.equal(updated.step.valid, playing.step.valid);
  assert.equal(updated.step.max_index, 19);
  assert.equal(updated.playing, true);
  assert.equal(updated.notice, '');
  assert.equal(replaceRun(updated, original, time(18)), updated);
  assert.equal(replaceRun(updated, { ...corrected }, time(18)), updated);
  const olderCycle = { ...run(6, [2, 4, 5]), generated_at: utc(20) };
  assert.equal(replaceRun(updated, olderCycle, time(20)), updated);
  assert.equal(replaceRun(startTimeline(original, time(12)), corrected, time(18)).step, corrected.steps[2]);
});

test('a stale or invalid response cannot overwrite a usable timeline', () => {
  const view = startTimeline(run(12, [12, 13]), time(14));
  for (const invalid of [run(6, [14]), run(18, []), run(18, [NaN]), run(18, [151])]) {
    assert.equal(replaceRun(view, invalid, time(30)), view);
  }
  const duplicate = run(18, [9, 7]);
  duplicate.steps[1].valid = duplicate.steps[0].valid;
  assert.equal(replaceRun(view, duplicate, time(30)), view);
});

test('the reviewed stale 18Z run has its 21.7 peak in the past, its 21.4 next peak ahead and a 0–40 scale', () => {
  const data = run(18, [17.7, 17.5, 19.5, 21.7, 14.3, 14.3, 20.8, 20.3, 21.4, 13]);
  const now = Date.parse('2026-12-18T17:42:00Z');
  const summary = forecastSummary(data, now);
  assert.equal(summary.runPeak, data.steps[3]);
  assert.equal(summary.nextPeak, data.steps[8]);
  assert.equal(summary.stale, true);
  assert.equal(summary.expired, false);
  assert.equal(summary.ceiling, 40);
  assert.equal(forecastSummary(data, time(42)).nextPeak, data.steps[8]);
  assert.equal(forecastSummary(data, time(42) + 1).nextPeak, data.steps[9]);
});

test('equal peaks choose the earliest qualifying frame, and the scale stays at a band boundary', () => {
  for (const [value, ceiling] of [[0, 40], [39.9, 40], [40, 55], [69, 70], [114, 115], [115, 150], [150, 150]]) {
    const data = run(6, [value, value, value, 0]);
    const summary = forecastSummary(data, time(7));
    assert.equal(summary.ceiling, ceiling);
    assert.equal(summary.runPeak, data.steps[0]);
    assert.equal(summary.nextPeak, data.steps[1]);
    assert.equal(forecastSummary(data, time(14)).ceiling, ceiling);
  }
  const future = run(18, [11, 13, 19]);
  assert.equal(forecastSummary(future, time(19)).nextPeak, future.steps[2]);
});

test('playback at 1.5× advances through remaining frames, stops at the end and only replays on demand', () => {
  assert.equal(PLAY_INTERVAL_MS, 933);
  const data = run(18, [11, 13, 19, 24]);
  const now = time(20);
  const start = startTimeline(data, now);
  const playing = togglePlayback(selectFrame(start, data.steps[0]), now);
  assert.equal(playing.step, data.steps[1]);
  assert.equal(playing.playing, true);
  const next = advanceFrame(playing);
  assert.equal(next.step, data.steps[2]);
  assert.equal(next.playingFrom, data.steps[1]);
  assert.equal(togglePlayback(next, now).playingFrom, undefined);
  assert.equal(selectFrame(next, data.steps[2]).playingFrom, undefined);
  assert.equal(replaceRun(next, run(19, [11, 12, 14]), now).playingFrom, undefined);
  assert.equal(selectFrame(next, data.steps[0]).playing, false);
  const end = advanceFrame(next);
  assert.equal(end.step, data.steps[3]);
  assert.equal(end.playingFrom, data.steps[2]);
  assert.equal(end.playing, false);
  assert.equal(advanceFrame(end), end);
  assert.equal(togglePlayback(end, now).step, data.steps[0]);
  assert.equal(togglePlayback(end, now).playingFrom, undefined);
});

test('expiry keeps old frames available to review without offering a next peak', () => {
  const data = run(12, [15, 27, 19]);
  const now = Date.parse('2027-01-10T00:00:00Z');
  const summary = forecastSummary(data, now);
  assert.equal(summary.expired, true);
  assert.equal(summary.nextPeak, undefined);
  assert.equal(summary.runPeak, data.steps[1]);
  const review = startTimeline(data, now);
  assert.equal(review.step, data.steps[2]);
  assert.equal(togglePlayback(review, now).step, data.steps[0]);
});

test('the saved forecast and every peak use UK land, including Northern Ireland and the Scottish islands', () => {
  assert.ok(validRun(bundled));
  const data = run(12, [12, 13]);
  for (const [lat, lon] of [[54.5, -6], [58.25, -6.5], [59, -3], [60.25, -1.25]]) {
    data.steps[0].peak = { lat, lon };
    assert.ok(validRun(data), [lat, lon].join(', '));
  }
});

test('unscoped, offshore or non-UK maxima cannot replace a verified run or win either peak', () => {
  const original = run(12, [17, 12, 11]);
  const now = time(13);
  const selected = startTimeline(original, now);
  const mixed = run(18, [149, 150]);
  const invalid = [{ ...mixed, index_scope: 'full-grid' }, { ...mixed, land_cells: 0 }];
  for (const [lat, lon] of [[55, 2], [53.35, -6.26], [54.15, -4.5], [49.19, -2.1], [50, 2], [58, -6.5]]) {
    invalid.push({ ...mixed, steps: [mixed.steps[0], { ...mixed.steps[1], peak: { lat, lon } }] });
  }
  for (const candidate of invalid) {
    assert.equal(validRun(candidate), false);
    const view = replaceRun(selected, candidate, now);
    assert.equal(view, selected);
    const summary = forecastSummary(view.data, now);
    assert.equal(summary.runPeak.max_index, 17);
    assert.equal(summary.nextPeak?.max_index, 12);
  }
});

test('the image, UTC time and UK peak must describe the same model step', () => {
  const data = run(18, [17, 12]);
  const [first, second] = data.steps;
  for (const patch of [{ file: first.file }, { valid: utc(22) }, { forecast_hour: 2 }, { forecast_hour: -1 }]) {
    assert.equal(validRun({ ...data, steps: [first, { ...second, ...patch }] }), false);
  }
  for (const bounds of [{ north: 54 }, { south: 57 }, { west: 0 }, { east: -3 }, { north: 90 }, { east: 181 }]) {
    assert.equal(validRun({ ...data, bounds: { ...data.bounds, ...bounds } }), false);
  }
});
