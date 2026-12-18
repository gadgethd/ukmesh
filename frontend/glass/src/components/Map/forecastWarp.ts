import type { Map } from 'maplibre-gl';
import type { TropoBounds } from '../../pages/tropoModel.js';
import { FLOW_HEIGHT, FLOW_WIDTH, SAMPLE_HEIGHT, SAMPLE_WIDTH, VECTOR_SCALE } from './forecastFlow.js';

const vertex = `#version 300 es
out vec2 uv;
void main() {
  uv = vec2(gl_VertexID & 1, gl_VertexID >> 1);
  gl_Position = vec4(2. * uv.x - 1., 1. - 2. * uv.y, 0., 1.);
}`;

const fragment = `#version 300 es
precision highp float;
in vec2 uv;
uniform sampler2D previous, nextFrame, displacement, labels;
uniform vec2 scale;
uniform float time, opacity;
out vec4 colour;

vec2 motion(vec2 p) {
  return (texture(displacement, p).rg * 255. - 128.) * scale;
}

void main() {
  // Backtrack from the display pixel to its midpoint vector. Then sample
  // the corresponding position in *each* model frame, in premultiplied RGBA.
  vec2 d = motion(uv);
  d = motion(uv + (0.5 - time) * d);
  vec4 a = texture(previous, uv - time * d);
  vec4 b = texture(nextFrame, uv + (1. - time) * d);
  colour = (1. - texture(labels, uv).a) * opacity * mix(a, b, time);
}`;

type Pair = {
  before: HTMLImageElement;
  after: HTMLImageElement;
  flow: Uint8Array;
  bounds: TropoBounds;
  duration: number;
  start: number;
};

/** Keep animation at the native weather resolution. Repainting a 4K vector
 * basemap with every weather frame makes the whole app judder on smaller GPUs.
 * The exact raster stays in MapLibre when paused, seeking or without WebGL 2.
 */
export class ForecastWarp {
  private gl?: WebGL2RenderingContext;
  private raf = 0;
  private readonly canvas = document.createElement('canvas');
  private readonly labels = document.createElement('canvas');
  private refreshLabels = true;
  private projection = new DOMMatrix();
  private program?: WebGLProgram;
  private uniforms: Record<string, WebGLUniformLocation | null> = {};
  private textures: WebGLTexture[] = [];
  private upload = false;
  private pair?: Pair;
  opacity = 1;
  private unavailable = false;
  constructor(private map: Map, private done: () => void) {
    this.canvas.className = 'tropo-motion';
    this.canvas.setAttribute('aria-hidden', 'true');
    this.canvas.addEventListener('webglcontextlost', () => {
      this.unavailable = true;
      this.done();
    });
  }

  get active() { return !!this.pair; }
  get holding() { return this.pair?.duration === 0; }

  // With pitch locked to zero the Mercator forecast rectangle projects to
  // a parallelogram, including during pinch zoom, rotation and panning.
  private place = () => {
    if (!this.pair) return;
    const { west, east, north, south } = this.pair.bounds;
    const a = this.map.project([west, north]);
    const b = this.map.project([east, north]);
    const d = this.map.project([west, south]);
    const { width, height } = this.canvas;
    const matrix = [(b.x-a.x)/width, (b.y-a.y)/width, (d.x-a.x)/height, (d.y-a.y)/height, a.x, a.y];
    this.projection = new DOMMatrix(matrix);
    this.canvas.style.transform = 'matrix(' + matrix.join(',') + ')';
  };

  private invalidateLabels = () => { this.refreshLabels = true; };

  // A full-map blend pass is expensive at 4K. Soften the moving layer only
  // over names that survived MapLibre's collision checks. Draw in forecast
  // coordinates so the mask moves with the map until labels settle again.
  private labelMask() {
    const mask = this.labels;
    mask.width = this.canvas.width * 2;
    mask.height = this.canvas.height * 2;
    const ctx = mask.getContext('2d');
    if (!ctx || !this.map.getLayer('towns')) return mask;
    ctx.setTransform(new DOMMatrix().scale(2).multiply(this.projection.inverse()));
    const size = Math.min(16, Math.max(12, this.map.getZoom() + 8));
    ctx.font = size + 'px system-ui';
    ctx.lineCap = 'round';
    ctx.beginPath();
    for (const town of this.map.queryRenderedFeatures({ layers: ['towns'] })) {
      if (town.geometry.type !== 'Point') continue;
      const { x, y } = this.map.project(town.geometry.coordinates as [number, number]);
      const name = town.properties['name:en'] ?? town.properties.name;
      const half = ctx.measureText(name).width / 2;
      ctx.moveTo(x - half, y);
      ctx.lineTo(x + half, y);
    }
    for (const [padding, alpha] of [[10, 0.2], [4, 0.42], [0, 0.6]]) {
      ctx.lineWidth = size + padding;
      ctx.globalAlpha = alpha;
      ctx.stroke();
    }
    return mask;
  }

  start(before: HTMLImageElement, after: HTMLImageElement, flow: Uint8Array, bounds: TropoBounds, duration: number) {
    if (!this.program || !this.gl || this.unavailable) return false;
    if (!this.active) {
      this.map.getCanvasContainer().appendChild(this.canvas);
      this.map.on('move', this.place);
      this.map.on('resize', this.place);
      this.map.on('idle', this.invalidateLabels);
      this.refreshLabels = true;
    }
    cancelAnimationFrame(this.raf);
    this.pair = { before, after, flow, bounds, duration, start: performance.now() };
    this.place();
    this.upload = true;
    this.render();
    return true;
  }

  stop() {
    if (!this.active) return;
    cancelAnimationFrame(this.raf);
    this.map.off('move', this.place);
    this.map.off('resize', this.place);
    this.map.off('idle', this.invalidateLabels);
    this.canvas.remove();
    this.pair = undefined;
  }

  prepare(image: HTMLImageElement) {
    if (this.unavailable) return false;
    if (this.canvas.width !== image.naturalWidth) this.canvas.width = image.naturalWidth;
    if (this.canvas.height !== image.naturalHeight) this.canvas.height = image.naturalHeight;
    if (!this.gl) {
      const gl = this.canvas.getContext('webgl2', { antialias:false, depth:false, stencil:false });
      if (!gl) { this.unavailable = true; return false; }
      this.gl = gl;
      this.init(gl);
      if (!this.program) this.dispose();
    }
    return !!this.program;
  }

  private init(gl: WebGL2RenderingContext) {
    const program = gl.createProgram();
    if (!program) return;
    this.program = program;
    for (const [type, text] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]] as const) {
      const shader = gl.createShader(type);
      if (!shader) return this.dispose();
      gl.shaderSource(shader, text);
      gl.compileShader(shader);
      gl.attachShader(program, shader);
      gl.deleteShader(shader);
    }
    gl.linkProgram(program);
    if (!gl.getProgramParameter(program, gl.LINK_STATUS)) return this.dispose();
    for (const name of ['previous', 'nextFrame', 'displacement', 'labels', 'scale', 'time', 'opacity']) {
      this.uniforms[name] = gl.getUniformLocation(program, name);
    }
    for (let i = 0; i < 4; i++) {
      const texture = gl.createTexture();
      if (!texture) return this.dispose();
      this.textures.push(texture);
    }
  }

  dispose() {
    this.stop();
    this.unavailable = true;
    const gl = this.gl;
    if (!gl) return;
    for (const texture of this.textures) gl.deleteTexture(texture);
    this.textures = [];
    this.uniforms = {};
    if (this.program) gl.deleteProgram(this.program);
    this.program = undefined;
    gl.getExtension('WEBGL_lose_context')?.loseContext();
    this.gl = undefined;
  }

  private render = () => {
    const { pair, program, gl } = this;
    if (!pair || !program || !gl) return;
    const u = this.uniforms;
    gl.useProgram(program);
    for (let i = 0; i < this.textures.length; i++) {
      gl.activeTexture(gl.TEXTURE0 + i);
      gl.bindTexture(gl.TEXTURE_2D, this.textures[i]);
      if (i === 3 ? !this.refreshLabels : !this.upload) continue;
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
      if (i < 2) {
        gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
        gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, i === 0 ? pair.before : pair.after);
      } else if (i === 2) {
        gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
        gl.texImage2D(gl.TEXTURE_2D, 0, gl.RG8, FLOW_WIDTH, FLOW_HEIGHT, 0, gl.RG, gl.UNSIGNED_BYTE, pair.flow);
      } else {
        gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, this.labelMask());
        this.refreshLabels = false;
      }
    }
    if (this.upload) {
      gl.viewport(0, 0, this.canvas.width, this.canvas.height);
      gl.uniform1i(u.previous, 0);
      gl.uniform1i(u.nextFrame, 1);
      gl.uniform1i(u.displacement, 2);
      gl.uniform1i(u.labels, 3);
      gl.uniform2f(u.scale, 1 / (VECTOR_SCALE * SAMPLE_WIDTH), 1 / (VECTOR_SCALE * SAMPLE_HEIGHT));
      this.upload = false;
    }
    // A zero-duration preview paints the unchanged first image once while
    // the map underneath it completes its one expensive redraw.
    const t = pair.duration ? Math.min(1, (performance.now() - pair.start) / pair.duration) : 0;
    gl.uniform1f(u.time, t);
    gl.uniform1f(u.opacity, this.opacity);
    gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
    if (!pair.duration) return;
    // Allow a queued time step to reuse this surface before settling back
    // on the exact map raster. A seek or pause still takes effect at once.
    this.raf = requestAnimationFrame(t < 1 ? this.render : this.done);
  };
}
