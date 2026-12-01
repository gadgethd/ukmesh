import assert from 'node:assert/strict';
import test from 'node:test';
import { runScheduledReadBursts } from './soakReadSchedule.js';

test('overdue bursts retain every ordinal and the original phase of the schedule', async () => {
  let now = 300, active = 0;
  const starts: number[][] = [];
  await runScheduledReadBursts(now, 5, 5, async ordinal => {
    assert.equal(active++, 0);
    starts.push([ordinal, now]);
    now += ordinal === 1 ? 13 : 1;
    active--;
  }, new AbortController().signal, {now: () => now, pause: async ms => { now += ms; }});
  assert.deepEqual(starts, [[1, 300], [2, 313], [3, 314], [4, 315], [5, 320]]);
});

test('aborting during an active burst stops before starting any overdue work', async () => {
  const controller = new AbortController(), ordinals: number[] = [];
  await assert.rejects(runScheduledReadBursts(0, 1, 10, async ordinal => {
    ordinals.push(ordinal); controller.abort();
  }, controller.signal), {name: 'AbortError'});
  assert.deepEqual(ordinals, [1]);
});
