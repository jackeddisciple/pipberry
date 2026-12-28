import { ROW, trace } from "./trace.ts";

export type V3 = [number, number, number];
export type Shot = {
  eye: V3;
  at: V3;
  /** Half the height of the picture, one unit from the lens. */
  zoom: number;
  lens: number;
  focus: number;
  light: [number, number];
  /** Where and how big each pip is, then its colour and how much it glows. */
  pips: Float32Array;
  /** Whatever else moves in the scene. */
  pose?: [number, number, number, number];
};
export type Film = { width: number; height: number; seconds: number; scene: string; gain: number; shot: (time: number, turn: number) => Shot };

const screen = `#version 300 es
void main() {
  gl_Position = vec4(vec2(gl_VertexID & 1, gl_VertexID >> 1) * 4.0 - 1.0, 0.0, 1.0);
}`;

const average = `#version 300 es
precision highp float;
uniform sampler2D sum;
out vec4 seen;
void main() {
  vec4 all = texelFetch(sum, ivec2(gl_FragCoord.xy), 0);
  seen = vec4(all.rgb / all.a, 1.0);
}`;

const develop = `#version 300 es
precision highp float;
uniform sampler2D plate;
uniform vec2 size;
uniform float gain;
uniform int frame;
out vec4 seen;
float hash(vec3 p) {
  p = fract(p * vec3(0.1031, 0.1030, 0.0973));
  p += dot(p, p.yzx + 33.33);
  return fract((p.x + p.y) * p.z);
}
vec3 soft(vec2 at, float level) {
  vec2 step_ = exp2(level) / size;
  vec3 sum = vec3(0.0);
  for (int y = -1; y <= 1; y++) for (int x = -1; x <= 1; x++) {
    sum += textureLod(plate, at + vec2(x, y) * step_, level).rgb * float((2 - abs(x)) * (2 - abs(y)));
  }
  return sum / 16.0;
}
void main() {
  vec2 at = gl_FragCoord.xy / size;
  vec3 c = texelFetch(plate, ivec2(gl_FragCoord.xy), 0).rgb;
  vec3 halo = (soft(at, 3.0) + soft(at, 4.0) + soft(at, 5.0) + soft(at, 6.0)) * 0.25;
  c = mix(c, halo, 0.055) * gain;
  // The shoulder bends the brightest channel and takes the others along, so that pink stays pink.
  float peak = max(c.r, max(c.g, c.b)) + 1e-6;
  float bent = peak * (1.0 + peak / 9.0) / (1.0 + peak * 0.92);
  c = mix(c / peak * bent, c * (1.0 + c / 9.0) / (1.0 + c * 0.92), 0.35);
  // Nothing may touch the edge: the page around it is black.
  vec2 rim = smoothstep(vec2(0.0), vec2(0.09), at) * smoothstep(vec2(0.0), vec2(0.09), 1.0 - at);
  c *= rim.x * rim.y;
  c = max(vec3(0.0), c - 0.0006);
  c = mix(c * 12.92, 1.055 * pow(max(c, vec3(1e-5)), vec3(1.0 / 2.4)) - 0.055, step(0.0031308, c));
  float grain = hash(vec3(gl_FragCoord.xy, float(frame))) + hash(vec3(gl_FragCoord.yx, float(frame) + 0.5)) - 1.0;
  seen = vec4(c + grain * (0.7 / 255.0) * step(0.002, max(c.r, max(c.g, c.b))), 1.0);
}`;

export class Studio {
  readonly #gl: WebGL2RenderingContext;
  readonly #film: Film;
  readonly #turns: number;
  readonly #size: [number, number];
  readonly #programs: Record<"trace" | "average" | "develop", WebGLProgram>;
  readonly #pips: WebGLTexture;
  readonly #cells: WebGLTexture;
  readonly #lists: WebGLTexture;
  readonly #sum: { map: WebGLTexture; into: WebGLFramebuffer };
  readonly #plate: { map: WebGLTexture; into: WebGLFramebuffer };

  constructor(canvas: HTMLCanvasElement, film: Film, scale: number, turns: number) {
    const gl = canvas.getContext("webgl2", { alpha: false, antialias: false, preserveDrawingBuffer: true, powerPreference: "high-performance" });
    if (!gl?.getExtension("EXT_color_buffer_float") || !gl.getExtension("EXT_float_blend")) throw new Error("the films need WebGL 2 with float targets");
    this.#gl = gl;
    this.#film = film;
    this.#turns = turns;
    this.#size = [Math.round(film.width * scale), Math.round(film.height * scale)];
    [canvas.width, canvas.height] = this.#size;
    this.#programs = { trace: this.#program(trace(film.scene)), average: this.#program(average), develop: this.#program(develop) };
    this.#pips = this.#map(gl.NEAREST);
    this.#cells = this.#map(gl.NEAREST);
    this.#lists = this.#map(gl.NEAREST);
    this.#sum = this.#target(gl.RGBA32F, 1);
    this.#plate = this.#target(gl.RGBA16F, 8);
  }

  shoot(frame: number, rate: number) {
    const gl = this.#gl;
    const [width, height] = this.#size;
    gl.viewport(0, 0, width, height);
    gl.bindFramebuffer(gl.FRAMEBUFFER, this.#sum.into);
    gl.clearColor(0, 0, 0, 0);
    gl.clear(gl.COLOR_BUFFER_BIT);
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.ONE, gl.ONE);
    for (let turn = 0; turn < this.#turns; turn++) {
      // The shutter is open for half of the time between two frames.
      this.#expose(this.#film.shot((frame + (0.5 * (turn + 0.5)) / this.#turns) / rate, turn), frame, turn);
      if (turn % 4 === 3) gl.readPixels(0, 0, 1, 1, gl.RGBA, gl.FLOAT, new Float32Array(4));
    }
    gl.disable(gl.BLEND);

    this.#use("average", this.#plate.into);
    this.#bind(0, this.#sum.map, "sum");
    gl.drawArrays(gl.TRIANGLES, 0, 3);
    gl.activeTexture(gl.TEXTURE0);
    gl.bindTexture(gl.TEXTURE_2D, this.#plate.map);
    gl.generateMipmap(gl.TEXTURE_2D);

    const at = this.#use("develop", null);
    this.#bind(0, this.#plate.map, "plate");
    gl.uniform2f(at("size"), width, height);
    gl.uniform1f(at("gain"), this.#film.gain);
    gl.uniform1i(at("frame"), frame);
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  }

  #expose(shot: Shot, frame: number, turn: number) {
    const gl = this.#gl;
    const many = shot.pips.length / 8;
    const grid = sorted(shot.pips, many);
    const rows = rowsOf(many);
    const pips = new Float32Array(rows * ROW * 8);
    pips.set(shot.pips.subarray(0, many * 4));
    pips.set(shot.pips.subarray(many * 4), rows * ROW * 4);
    gl.activeTexture(gl.TEXTURE0);
    gl.bindTexture(gl.TEXTURE_2D, this.#pips);
    gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA32F, ROW, rows * 2, 0, gl.RGBA, gl.FLOAT, pips);
    gl.bindTexture(gl.TEXTURE_2D, this.#cells);
    gl.texImage2D(gl.TEXTURE_2D, 0, gl.RG32UI, ROW, grid.cells.length / ROW / 2, 0, gl.RG_INTEGER, gl.UNSIGNED_INT, grid.cells);
    gl.bindTexture(gl.TEXTURE_2D, this.#lists);
    gl.texImage2D(gl.TEXTURE_2D, 0, gl.R32UI, ROW, grid.lists.length / ROW, 0, gl.RED_INTEGER, gl.UNSIGNED_INT, grid.lists);
    const at = this.#use("trace", this.#sum.into);
    const ahead = unit(minus(shot.at, shot.eye));
    const right = unit(cross(ahead, [0, 1, 0]));
    this.#bind(0, this.#pips, "pips");
    this.#bind(1, this.#cells, "cells");
    this.#bind(2, this.#lists, "lists");
    gl.uniform3i(at("grid"), ...grid.size);
    gl.uniform4f(at("pose"), ...(shot.pose ?? [0, 0, 0, 0]));
    gl.uniform3f(at("low"), ...grid.low);
    gl.uniform3f(at("high"), ...grid.high);
    gl.uniform2f(at("size"), ...this.#size);
    gl.uniform1i(at("turn"), turn);
    gl.uniform1i(at("frame"), frame);
    gl.uniform1i(at("many"), many);
    gl.uniform3f(at("eye"), ...shot.eye);
    gl.uniform3f(at("ahead"), ...ahead);
    gl.uniform3f(at("right"), ...right);
    gl.uniform3f(at("up"), ...cross(right, ahead));
    gl.uniform1f(at("zoom"), shot.zoom);
    gl.uniform1f(at("lens"), shot.lens);
    gl.uniform1f(at("focus"), shot.focus);
    gl.uniform2f(at("light"), ...shot.light);
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  }

  #use(name: "trace" | "average" | "develop", into: WebGLFramebuffer | null) {
    const program = this.#programs[name];
    this.#gl.bindFramebuffer(this.#gl.FRAMEBUFFER, into);
    // biome-ignore lint/correctness/useHookAtTopLevel: this one is of WebGL, not of React.
    this.#gl.useProgram(program);
    return (uniform: string) => this.#gl.getUniformLocation(program, uniform);
  }

  #bind(unit: number, map: WebGLTexture, name: string) {
    const gl = this.#gl;
    gl.activeTexture(gl.TEXTURE0 + unit);
    gl.bindTexture(gl.TEXTURE_2D, map);
    gl.uniform1i(gl.getUniformLocation(gl.getParameter(gl.CURRENT_PROGRAM), name), unit);
  }

  #map(filter: number) {
    const gl = this.#gl;
    const map = gl.createTexture();
    gl.bindTexture(gl.TEXTURE_2D, map);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, filter);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, filter === gl.NEAREST ? gl.NEAREST : gl.LINEAR);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
    return map;
  }

  #target(format: number, levels: number) {
    const gl = this.#gl;
    const map = this.#map(levels > 1 ? gl.LINEAR_MIPMAP_LINEAR : gl.NEAREST);
    gl.texStorage2D(gl.TEXTURE_2D, levels, format, ...this.#size);
    const into = gl.createFramebuffer();
    gl.bindFramebuffer(gl.FRAMEBUFFER, into);
    gl.framebufferTexture2D(gl.FRAMEBUFFER, gl.COLOR_ATTACHMENT0, gl.TEXTURE_2D, map, 0);
    return { map, into };
  }

  #program(fragment: string) {
    const gl = this.#gl;
    const program = gl.createProgram();
    for (const [type, source] of [
      [gl.VERTEX_SHADER, screen],
      [gl.FRAGMENT_SHADER, fragment],
    ] as const) {
      const shader = gl.createShader(type);
      if (!shader) throw new Error("the graphics context is lost");
      gl.shaderSource(shader, source);
      gl.compileShader(shader);
      if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) throw new Error(gl.getShaderInfoLog(shader) ?? "a shader does not compile");
      gl.attachShader(program, shader);
    }
    gl.linkProgram(program);
    if (!gl.getProgramParameter(program, gl.LINK_STATUS)) throw new Error(gl.getProgramInfoLog(program) ?? "a program does not link");
    return program;
  }
}

const rowsOf = (count: number) => Math.max(1, Math.ceil(count / ROW));

/** Which pips reach into each cell of a grid around all of them. */
function sorted(pips: Float32Array, many: number) {
  const low: V3 = [Infinity, Infinity, Infinity];
  const high: V3 = [-Infinity, -Infinity, -Infinity];
  const get = (i: number) => pips[i] ?? 0;
  for (let i = 0; i < many; i++) {
    const r = get(i * 4 + 3);
    for (const k of [0, 1, 2] as const) {
      low[k] = Math.min(low[k], get(i * 4 + k) - r - 1e-3);
      high[k] = Math.max(high[k], get(i * 4 + k) + r + 1e-3);
    }
  }
  if (!many) return { low: [0, 0, 0] as V3, high: [1, 1, 1] as V3, size: [1, 1, 1] as V3, cells: new Uint32Array(ROW * 2), lists: new Uint32Array(ROW) };
  const wide = minus(high, low);
  const cell = Math.cbrt((wide[0] * wide[1] * wide[2]) / Math.max(200, many * 1.4));
  const size = wide.map((w) => Math.min(160, Math.max(1, Math.round(w / cell)))) as V3;
  const all = size[0] * size[1] * size[2];
  const each = (visit: (at: number, i: number) => void) => {
    for (let i = 0; i < many; i++) {
      const r = get(i * 4 + 3);
      const from = [0, 1, 2].map((k) => Math.max(0, Math.floor(((get(i * 4 + k) - r - (low[k] ?? 0)) / (wide[k] ?? 1)) * (size[k] ?? 1)))) as V3;
      const to = [0, 1, 2].map((k) => Math.min((size[k] ?? 1) - 1, Math.floor(((get(i * 4 + k) + r - (low[k] ?? 0)) / (wide[k] ?? 1)) * (size[k] ?? 1)))) as V3;
      for (let z = from[2]; z <= to[2]; z++) for (let y = from[1]; y <= to[1]; y++) for (let x = from[0]; x <= to[0]; x++) visit(x + size[0] * (y + size[1] * z), i);
    }
  };
  // Where the list of each cell begins and ends, then the lists, one after another.
  const cells = new Uint32Array(rowsOf(all) * ROW * 2);
  const add = (at: number, by: number) => {
    cells[at] = (cells[at] ?? 0) + by;
  };
  each((at) => add(at * 2 + 1, 1));
  let sum = 0;
  for (let at = 0; at < all; at++) {
    const count = cells[at * 2 + 1] ?? 0;
    cells[at * 2] = cells[at * 2 + 1] = sum;
    sum += count;
  }
  const lists = new Uint32Array(rowsOf(sum) * ROW);
  each((at, i) => {
    lists[cells[at * 2 + 1] ?? 0] = i;
    add(at * 2 + 1, 1);
  });
  return { low, high, size, cells, lists };
}

const minus = (a: V3, b: V3): V3 => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
const cross = (a: V3, b: V3): V3 => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
const unit = (a: V3): V3 => {
  const length = Math.hypot(...a);
  return [a[0] / length, a[1] / length, a[2] / length];
};
