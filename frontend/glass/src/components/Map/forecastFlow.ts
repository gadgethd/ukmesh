// One vector per 4 × 4 samples. This fixed working size is independent of
// viewport, zoom and device pixel ratio. The PNGs are already in Web Mercator.
export const SAMPLE_WIDTH = 128;
export const SAMPLE_HEIGHT = 96;
const PITCH = 4;
export const FLOW_WIDTH = SAMPLE_WIDTH / PITCH;
export const FLOW_HEIGHT = SAMPLE_HEIGHT / PITCH;
export const VECTOR_SCALE = 8;
const RANGE = 12;
const PAD = RANGE + 4;
const STRIDE = SAMPLE_WIDTH + 2 * PAD;

export function sampleForecast(image: CanvasImageSource): Uint8Array {
  const canvas = document.createElement('canvas');
  canvas.width = SAMPLE_WIDTH;
  canvas.height = SAMPLE_HEIGHT;
  const ctx = canvas.getContext('2d', { willReadFrequently: true })!;
  ctx.drawImage(image, 0, 0, SAMPLE_WIDTH, SAMPLE_HEIGHT);
  const pixels = ctx.getImageData(0, 0, SAMPLE_WIDTH, SAMPLE_HEIGHT).data;
  const samples = new Uint8Array(SAMPLE_WIDTH * SAMPLE_HEIGHT);
  // Transparency carries most of the structure below the ducting threshold.
  // Include colour so peaks in equally opaque areas can move independently.
  for (let i = 0; i < samples.length; i++) {
    const p = 4 * i;
    samples[i] = Math.round(pixels[p + 3] * (.55 + (.3 * pixels[p] + .15 * pixels[p + 1]) / 255));
  }
  return samples;
}

function padded(samples: Uint8Array) {
  const grid = new Uint8Array(STRIDE * (SAMPLE_HEIGHT + 2 * PAD));
  for (let y = 0; y < SAMPLE_HEIGHT; y++) {
    grid.set(samples.subarray(y * SAMPLE_WIDTH, (y + 1) * SAMPLE_WIDTH), (y + PAD) * STRIDE + PAD);
  }
  return grid;
}

// Compare overlapping 9 × 9 patches. Normalising by energy tolerates changes
// in strength, while a small distance cost keeps ambiguous matches local.
function cost(a: Uint8Array, b: Uint8Array, centre: number, dx: number, dy: number, stride: number) {
  const offset = dy * STRIDE + dx;
  let mismatch = 0, energy = 0;
  for (let y = -4; y <= 4; y += stride) {
    const row = centre + y * STRIDE;
    for (let i = row - 4; i <= row + 4; i += stride) {
      const u = a[i], v = b[i + offset];
      mismatch += (u - v) * (u - v);
      energy += u * u + v * v;
    }
  }
  return energy ? mismatch / energy + (dx * dx + dy * dy) * .0004 : 1;
}

/** Estimate local motion in both directions and accumulate at the midpoint
 * of each match. Pixels with no counterpart can't drag unrelated systems.
 * The shader reads the result as a linearly filtered, unsigned RG texture.
 */
export function forecastFlow(before: Uint8Array, after: Uint8Array): Uint8Array {
  const a = padded(before), b = padded(after);
  const count = FLOW_WIDTH * FLOW_HEIGHT;
  const vx = new Float32Array(count), vy = new Float32Array(count), weight = new Float32Array(count);
  function gather(source: Uint8Array, target: Uint8Array, sign: number) {
    for (let y = 0; y < FLOW_HEIGHT; y++) for (let x = 0; x < FLOW_WIDTH; x++) {
      const centre = (y * PITCH + 2 + PAD) * STRIDE + x * PITCH + 2 + PAD;
      let peak = 0;
      for (let j = -4; j <= 4; j += 2) for (let i = -4; i <= 4; i += 2) {
        peak = Math.max(peak, source[centre + j * STRIDE + i]);
      }
      if (peak < 5) continue;
      let best = cost(source, target, centre, 0, 0, 2), dx = 0, dy = 0;
      if (best > .0004) {
        for (let j = -RANGE; j <= RANGE; j += 3) for (let i = -RANGE; i <= RANGE; i += 3) {
          const score = cost(source, target, centre, i, j, 2);
          if (score < best) { best = score; dx = i; dy = j; }
        }
        const coarseX = dx, coarseY = dy;
        best = cost(source, target, centre, 0, 0, 1);
        dx = dy = 0;
        for (let j = Math.max(-RANGE, coarseY - 2); j <= Math.min(RANGE, coarseY + 2); j++) {
          for (let i = Math.max(-RANGE, coarseX - 2); i <= Math.min(RANGE, coarseX + 2); i++) {
            const score = cost(source, target, centre, i, j, 1);
            if (score < best) { best = score; dx = i; dy = j; }
          }
        }
      }
      if (best >= .35) continue;
      const mx = x + dx / (2 * PITCH), my = y + dy / (2 * PITCH);
      const confidence = peak * (.35 - best) ** 2;
      for (let j = Math.floor(my); j <= Math.ceil(my); j++) for (let i = Math.floor(mx); i <= Math.ceil(mx); i++) {
        if (i < 0 || i >= FLOW_WIDTH || j < 0 || j >= FLOW_HEIGHT) continue;
        const k = i + j * FLOW_WIDTH;
        const w = confidence * (1 - Math.abs(mx - i)) * (1 - Math.abs(my - j));
        weight[k] += w;
        vx[k] += w * dx * sign;
        vy[k] += w * dy * sign;
      }
    }
  }
  gather(a, b, 1);
  gather(b, a, -1);

  // Smooth with neighbouring evidence to fill gaps without extending motion
  // across the whole chart. 128 encodes exact zero, including empty ocean.
  const flow = new Uint8Array(2 * count);
  for (let y = 0; y < FLOW_HEIGHT; y++) for (let x = 0; x < FLOW_WIDTH; x++) {
    let u = 0, v = 0, sum = 0;
    for (let j = Math.max(0, y - 1); j <= Math.min(FLOW_HEIGHT - 1, y + 1); j++) {
      for (let i = Math.max(0, x - 1); i <= Math.min(FLOW_WIDTH - 1, x + 1); i++) {
        const k = i + j * FLOW_WIDTH;
        const w = (x === i ? 2 : 1) * (y === j ? 2 : 1);
        sum += w * weight[k];
        u += w * vx[k];
        v += w * vy[k];
      }
    }
    const k = 2 * (y * FLOW_WIDTH + x);
    flow[k] = 128 + Math.round(VECTOR_SCALE * u / (sum || 1));
    flow[k + 1] = 128 + Math.round(VECTOR_SCALE * v / (sum || 1));
  }
  return flow;
}
