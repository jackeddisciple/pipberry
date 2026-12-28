import { ease, mix } from "./ease.ts";
import { random } from "./random.ts";
import type { Film, V3 } from "./studio.ts";
import { events, left, pieces } from "./timing.ts";

/** One bead for each event of a run that failed. All but those that the failure needs fall away. */
const seconds = 5.4;
const gathered = 3.05;
const r = 0.0225;
const pitch = 0.0465;
const [wide, tall, deep] = [121, 20, 18];

const scene = `
const bool FLOOR = false;
const int LEGS = 9;
float floorFades(vec3 p) {
  return 0.0;
}
float glass(vec3 p) {
  return FAR;
}
float metal(vec3 p) {
  return FAR;
}
bool nearMetal(vec3 o, vec3 d) {
  return false;
}
vec2 bounds(vec3 o, vec3 d) {
  return vec2(1.0, 0.0);
}
vec3 sky(vec3 d) {
  float key = 8.0 * window(d, vec3(-0.55, 1.0, 0.25), vec3(1.0, 0.0, 0.0), vec2(0.50, 0.50), 0.08);
  float left = 7.0 * window(d, vec3(-1.0, 0.25, -0.25), vec3(0.0, 0.0, 1.0), vec2(0.20, 0.70), 0.04);
  float right = 4.0 * window(d, vec3(1.0, 0.20, -0.50), vec3(0.0, 0.0, 1.0), vec2(0.14, 0.70), 0.03);
  float front = 0.55 * window(d, vec3(0.45, 0.45, 1.0), vec3(1.0, 0.0, 0.0), vec2(0.50, 0.55), 0.25);
  return (key + front) * vec3(1.0, 0.985, 0.97) + (left + right) * vec3(0.95, 0.975, 1.0);
}`;

const roll = random(11);
const pink: V3 = [1, 0.107, 0.291];
const greys: V3[] = [
  [0.8, 0.8, 0.81],
  [0.45, 0.45, 0.47],
  [0.1, 0.1, 0.11],
];
interface Bead {
  home: V3;
  paint: V3;
  /** Its place in the two rows of what is left, or when it falls and which way. */
  stays?: V3;
  goes: number;
  drift: V3;
}
const kept = new Set(Array.from({ length: left }, (_, i) => Math.floor(((i + 0.15 + 0.7 * roll()) / left) * events)));
let place = 0;
const beads: Bead[] = Array.from({ length: events }, (_, i) => {
  // Counted along the block, so that those that stay are spread over all of it.
  const [x, rest] = [Math.floor(i / (tall * deep)), i % (tall * deep)];
  const [y, z] = [Math.floor(((rest * 7) % (tall * deep)) / deep), (rest * 7) % deep];
  const jog = () => (roll() - 0.5) * 0.3 * r;
  const home: V3 = [(x - (wide - 1) / 2) * pitch + jog(), (y - (tall - 1) / 2) * pitch + jog(), (z - (deep - 1) / 2) * pitch + jog()];
  const piece = pieces.find((p) => x / wide >= p.from && x / wide < p.to) ?? pieces[0];
  const goes = (piece?.goes ?? 0) + 0.16 * (y / tall) + 0.14 * roll() * roll();
  const drift: V3 = [(roll() - 0.5) * 0.5, -0.1 * roll(), (roll() - 0.5) * 0.5];
  const shade = roll();
  const paint = greys[shade < 0.62 ? 0 : shade < 0.86 ? 1 : 2] as V3;
  if (!kept.has(i)) return { home, paint, goes, drift };
  const n = place++;
  const stays: V3 = [(Math.floor(n / 2) - (left / 2 - 1) / 2) * 0.112, n % 2 ? -0.085 : 0.085, 0];
  return { home, paint: n === left - 1 ? pink : (greys[0] as V3), goes, drift, stays };
});

export const film: Film = {
  width: 1600,
  height: 800,
  seconds,
  scene,
  gain: 0.7,
  shot(time) {
    const where: number[] = [];
    const how: number[] = [];
    for (const { home, paint, stays, goes, drift } of beads) {
      if (stays) {
        // Each leaves for its row a little after the one before it.
        const late = (stays[0] / 5.5 + 0.5) * 0.35;
        const apart = 1 - ease(0, 0.5, time) + ease(gathered + late, gathered + late + 0.85, time);
        where.push(...home.map((h, k) => mix(h, stays[k] ?? 0, apart)), mix(r, 0.047, apart));
        const flash = paint === pink ? 0.35 + 1.3 * (1 - apart) : 0;
        how.push(...paint, flash);
        continue;
      }
      const grown = ease(0.05, 0.3, time - (home[0] / 5.6 + 0.5) * 0.4);
      if (grown === 0) continue;
      const t = Math.max(0, time - goes);
      const y = home[1] + drift[1] * t - 4.2 * t * t;
      if (y < -1.7) continue;
      where.push(home[0] + drift[0] * t, y, home[2] + drift[2] * t, r * grown);
      how.push(...paint, 0);
    }
    const near = 1 - Math.cos((2 * Math.PI * time) / seconds);
    const eye: V3 = [-0.9 * near, 0.35 + 0.45 * near, 8.2];
    return { eye, at: [0, 0, 0], zoom: 0.182, lens: 0.05, focus: Math.hypot(...eye) - 0.05 - 0.2 * near, light: [1, 1], pips: Float32Array.from([...where, ...how]) };
  },
};
