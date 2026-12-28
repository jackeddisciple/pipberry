/** How many numbers are in a row of the tables that say where the pips are. */
export const ROW = 2048;

/** Follows light backwards from the lens. A film adds `glass`, `metal`, `nearMetal`, `bounds`, `sky` and `FLOOR`. */
export const trace = (scene: string) => `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;

uniform vec2 size;
uniform int turn, frame, many;
uniform vec3 eye, right, up, ahead;
uniform float zoom, lens, focus, time;
uniform vec2 light;
uniform sampler2D pips;
uniform highp usampler2D cells, lists;
uniform vec3 low, high;
uniform ivec3 grid;
uniform vec4 pose;
out vec4 seen;

const float FAR = 1e9;
const float TAU = 6.28318530718;

uint state;
uint stir(uint v) {
  v = v * 747796405u + 2891336453u;
  v = ((v >> ((v >> 28u) + 4u)) ^ v) * 277803737u;
  return (v >> 22u) ^ v;
}
float roll() {
  state = stir(state);
  return float(state >> 8u) / 16777216.0;
}
// The first dimensions are spread evenly instead of by chance, which takes most of the noise away.
const float STEPS[6] = float[6](0.8566749, 0.7338919, 0.6287067, 0.5385973, 0.4614030, 0.3952725);
float even(int k) {
  return fract(roll() * 0.0 + float(stir(state + uint(k) * 7919u) >> 8u) / 16777216.0 + float(turn) * STEPS[k]);
}

float smin(float a, float b, float k) {
  float h = max(k - abs(a - b), 0.0) / k;
  return min(a, b) - h * h * k * 0.25;
}
float seg(vec2 p, vec2 a, vec2 b, float r) {
  vec2 q = p - a, s = b - a;
  return length(q - s * clamp(dot(q, s) / dot(s, s), 0.0, 1.0)) - r;
}
ivec2 spot(int i) {
  return ivec2(i % ${ROW}, i / ${ROW});
}
/** The nearest pip, looked for in a grid of cells. */
void reach(vec3 o, vec3 d, int last, inout float best, inout int what, inout int id) {
  vec3 cell = (high - low) / vec3(grid), i = 1.0 / d;
  vec3 a = (low - o) * i, b = (high - o) * i, n = min(a, b), f = max(a, b);
  float t = max(0.0, max(n.x, max(n.y, n.z))), end = min(f.x, min(f.y, f.z));
  if (t >= end) return;
  ivec3 c = clamp(ivec3(floor((o + d * t - low) / cell)), ivec3(0), grid - 1), way = ivec3(sign(d));
  vec3 step_ = abs(cell * i), next = (low + (vec3(c) + step(0.0, d)) * cell - o) * i;
  for (int k = 0; k < 400; k++) {
    uvec2 held = texelFetch(cells, spot(c.x + grid.x * (c.y + grid.y * c.z)), 0).rg;
    for (uint j = held.x; j < held.y; j++) {
      int at = int(texelFetch(lists, spot(int(j)), 0).r);
      if (at == last) continue;
      vec4 s = texelFetch(pips, spot(at), 0);
      vec3 q = o - s.xyz;
      float m = dot(q, d), h = m * m - dot(q, q) + s.w * s.w;
      if (h <= 0.0) continue;
      float hit = -m - sqrt(h);
      if (hit > 1e-4 && hit < best) { best = hit; what = 1; id = at; }
    }
    float leave = min(next.x, min(next.y, next.z));
    if (best <= leave || leave >= end) return;
    if (next.x == leave) { c.x += way.x; next.x += step_.x; }
    else if (next.y == leave) { c.y += way.y; next.y += step_.y; }
    else { c.z += way.z; next.z += step_.z; }
    if (any(lessThan(c, ivec3(0))) || any(greaterThanEqual(c, grid))) return;
  }
}
/** A light far away, seen through a rectangular window. */
float window(vec3 d, vec3 c, vec3 u, vec2 half_, float soft) {
  c = normalize(c);
  u = normalize(u - c * dot(u, c));
  float z = dot(d, c);
  if (z <= 0.0) return 0.0;
  vec2 q = half_ - abs(vec2(dot(d, u), dot(d, cross(c, u))) / z);
  return smoothstep(0.0, soft, min(q.x, q.y));
}

${scene}

vec3 ball(float a, float b) {
  float z = 2.0 * a - 1.0, s = sqrt(max(0.0, 1.0 - z * z));
  return vec3(s * cos(TAU * b), s * sin(TAU * b), z);
}
float schlick(float c, float f) {
  float m = clamp(1.0 - c, 0.0, 1.0), m2 = m * m;
  return f + (1.0 - f) * m2 * m2 * m;
}
float fresnel(float c, float eta) {
  float s2 = eta * eta * (1.0 - c * c);
  if (s2 >= 1.0) return 1.0;
  float t = sqrt(1.0 - s2);
  float a = (eta * c - t) / (eta * c + t), b = (c - eta * t) / (c + eta * t);
  return 0.5 * (a * a + b * b);
}
vec3 slopeOfGlass(vec3 p) {
  const vec2 e = vec2(4e-4, -4e-4);
  return normalize(e.xyy * glass(p + e.xyy) + e.yyx * glass(p + e.yyx) + e.yxy * glass(p + e.yxy) + e.xxx * glass(p + e.xxx));
}
vec3 slopeOfMetal(vec3 p) {
  const vec2 e = vec2(4e-4, -4e-4);
  return normalize(e.xyy * metal(p + e.xyy) + e.yyx * metal(p + e.yyx) + e.yxy * metal(p + e.yxy) + e.xxx * metal(p + e.xxx));
}

vec3 follow(vec3 o, vec3 d) {
  vec3 sum = vec3(0.0), left = vec3(1.0);
  bool inside = false;
  int last = -1;
  for (int leg = 0; leg < LEGS; leg++) {
    float best = FAR;
    int what = 0, id = -1;
    if (inside) {
      float t = 0.0;
      for (int i = 0; i < 64; i++) {
        float s = -glass(o + d * t);
        if (s < 2e-4) break;
        t += s;
      }
      best = t;
      what = 2;
    } else {
      if (many > 0) reach(o, d, last, best, what, id);
      if (FLOOR && d.y < 0.0 && o.y > 0.0) {
        float t = -o.y / d.y;
        if (t < best) { best = t; what = 4; }
      }
      vec2 span = bounds(o, d);
      if (span.x < span.y) {
        float t = max(span.x, 0.0), end = min(span.y, best);
        bool wire = nearMetal(o, d);
        for (int i = 0; i < 110 && t < end; i++) {
          vec3 p = o + d * t;
          float g = glass(p), m = wire ? metal(p) : FAR;
          float s = min(g, m);
          if (s < 2.5e-4) { best = t; what = g < m ? 2 : 3; break; }
          t += s;
        }
      }
    }
    if (what == 0) return sum + left * sky(d);

    vec3 p = o + d * best;
    last = -1;
    if (what == 1) {
      vec4 b = texelFetch(pips, spot(id), 0), paint = texelFetch(pips, spot(id) + ivec2(0, (many + ${ROW - 1}) / ${ROW}), 0);
      vec3 n = (p - b.xyz) / b.w;
      float f = schlick(-dot(d, n), 0.06);
      sum += left * paint.rgb * paint.a;
      if (roll() < f) {
        d = normalize(reflect(d, n) + 0.035 * ball(roll(), roll()));
        if (dot(d, n) < 0.0) d = reflect(d, n);
      } else {
        left *= paint.rgb;
        d = normalize(n + ball(roll(), roll()) * 0.999);
      }
      o = p;
      last = id;
    } else if (what == 2) {
      vec3 n = slopeOfGlass(p);
      if (inside) {
        n = -n;
        left *= exp(-best * vec3(0.55, 0.42, 0.40));
      }
      float c = min(1.0, -dot(d, n));
      if (c < 0.0) { n = -n; c = -c; }
      float eta = inside ? 1.48 : 1.0 / 1.48;
      if (roll() < fresnel(c, eta)) {
        d = reflect(d, n);
        o = p + n * 1.5e-3;
      } else {
        d = normalize(eta * d + (eta * c - sqrt(max(0.0, 1.0 - eta * eta * (1.0 - c * c)))) * n);
        o = p - n * 1.5e-3;
        inside = !inside;
      }
    } else if (what == 3) {
      vec3 n = slopeOfMetal(p);
      left *= vec3(0.62, 0.62, 0.64);
      d = normalize(reflect(d, n) + 0.05 * ball(roll(), roll()));
      if (dot(d, n) < 0.0) d = reflect(d, n);
      o = p + n * 1.5e-3;
    } else {
      vec3 n = normalize(vec3(0.0, 1.0, 0.0) + 0.045 * ball(roll(), roll()));
      left *= schlick(-dot(d, n), 0.05) * floorFades(p);
      d = reflect(d, n);
      if (d.y <= 0.0) return sum;
      o = p + vec3(0.0, 1e-3, 0.0);
    }
    float most = max(left.r, max(left.g, left.b));
    if (most < 0.004) return sum;
    if (leg > 6) {
      float keep = min(0.96, most);
      if (roll() > keep) return sum;
      left /= keep;
    }
  }
  return sum;
}

void main() {
  uvec2 at = uvec2(gl_FragCoord.xy);
  state = stir(at.x + stir(at.y + stir(uint(frame))));
  float a = even(0), b = even(1), c = even(2), e = even(3);
  state = stir(state ^ uint(turn) * 2654435769u);
  // A tent for a pixel, a disc for the lens.
  vec2 jog = vec2(a < 0.5 ? sqrt(2.0 * a) - 1.0 : 1.0 - sqrt(2.0 - 2.0 * a), b < 0.5 ? sqrt(2.0 * b) - 1.0 : 1.0 - sqrt(2.0 - 2.0 * b));
  vec2 v = (2.0 * (gl_FragCoord.xy + jog * 0.75) - size) / size.y * zoom;
  vec3 aim = eye + (ahead + right * v.x + up * v.y) * focus;
  vec2 disc = lens * sqrt(c) * vec2(cos(TAU * e), sin(TAU * e));
  vec3 from = eye + right * disc.x + up * disc.y;
  vec3 got = follow(from, normalize(aim - from));
  if (any(isnan(got)) || any(isinf(got))) got = vec3(0.0);
  float peak = max(got.r, max(got.g, got.b));
  seen = vec4(got * min(1.0, 14.0 / max(peak, 1e-6)), 1.0);
}`;
