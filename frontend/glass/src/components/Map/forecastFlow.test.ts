import assert from 'node:assert/strict';
import test from 'node:test';
import {
  FLOW_WIDTH, FLOW_HEIGHT, SAMPLE_WIDTH as W, SAMPLE_HEIGHT as H, VECTOR_SCALE, forecastFlow,
} from './forecastFlow.js';

function field(...centres: [number, number][]) {
  return Uint8Array.from({ length: W * H }, (_, i) => {
    const x = i % W, y = Math.floor(i / W);
    return Math.max(0, ...centres.map(([cx, cy]) => 190 - 42 * Math.hypot(x - cx, y - cy)));
  });
}

function read(flow: Uint8Array, x: number, y: number) {
  const index = Math.floor(x * FLOW_WIDTH / W) + Math.floor(y * FLOW_HEIGHT / H) * FLOW_WIDTH;
  return [flow[2 * index], flow[2 * index + 1]].map(n => (n - 128) / VECTOR_SCALE);
}

test('opposing weather features have distinct local velocities and a fixed feature stays still', () => {
  const before = field([30, 22], [90, 54], [62, 74]);
  const after = field([38, 22], [82, 46], [62, 74]);
  const flow = forecastFlow(before, after);
  const backward = forecastFlow(after, before);
  for (const [x, y, dx, dy] of [[34, 22, 8, 0], [86, 50, -8, -8], [62, 74, 0, 0], [2, 2, 0, 0]]) {
    const [vx, vy] = read(flow, x, y);
    assert.ok(Math.abs(vx - dx) < .6 && Math.abs(vy - dy) < .6, `velocity at ${x},${y} was ${vx},${vy}`);
    const [rx, ry] = read(backward, x, y);
    assert.ok(Math.abs(rx + vx) < .2 && Math.abs(ry + vy) < .2);
  }
});

test('unchanged fields, missing counterparts and opposite map edges do not invent movement', () => {
  const current = field([6, 77], [95, 21], [126, 48]);
  for (const [a, b] of [[current, current], [field(), current], [field([126, 48]), field([1, 49])]]) {
    const flow = forecastFlow(a, b);
    assert.equal(flow.length, 2 * FLOW_WIDTH * FLOW_HEIGHT);
    assert.ok(flow.every(n => n === 128));
  }
});
