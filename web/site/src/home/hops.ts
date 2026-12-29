/**
 * The way of the berry over the heading, word by word and into the bucket. All of it follows from the time alone, so
 * whoever asks for the last moment gets the heading as it rests. Lengths are in em, times in seconds, and y goes down.
 */

/** The middle of what the berry sits on, how far down its top is, and in which line. */
export interface Spot {
  x: number;
  y: number;
  line: number;
}
/** Where the berry comes from, how big it is there, and how far up from there it can go and still be seen. */
export interface Start extends Spot {
  size: number;
  room: number;
}
interface Leap {
  from: Spot;
  to: Spot;
  start: number;
  lasts: number;
  /** How fast it goes up at first. */
  up: number;
  turns: number;
}
export interface Trip {
  from: Start;
  legs: Leap[];
  home: Spot;
  /** When it is so close over the bucket that it has to go in behind the letters. */
  dives: number;
  ends: number;
}

const GRAVITY = 48;
/** For how long the berry gathers itself before it leaves, stays on a letter, and rocks in the bucket. */
const CROUCH = 0.22;
const TOUCH = 0.1;
const SETTLE = 1.5;
/** How far a letter gives way, how high the wave of the dive lifts one, and how fast that wave is. */
const GIVE = 0.11;
const LIFT = 0.17;
const SPEED = 17;
const LEAN = 11;

const mix = (a: number, b: number, share: number) => a + (b - a) * share;
const smooth = (share: number) => {
  const s = Math.min(1, Math.max(0, share));
  return s * s * (3 - 2 * s);
};
const ring = (since: number, fast: number, fades: number) => (since <= 0 ? 0 : Math.exp(-fades * since) * Math.sin(fast * since));
/** What a letter does that is stepped on: it goes down with the berry, and swings when it is rid of it. */
const dent = (since: number) => (since < TOUCH ? Math.sin((Math.PI * since) / TOUCH) : -0.4 * ring(since - TOUCH, 26, 9));
const calm = (since: number) => 1 - smooth((since - SETTLE + 0.5) / 0.5);
const falls = (far: number) => Math.sqrt((2 * far) / GRAVITY);
const squeezed = (by: number) => ({ wide: 1 + 0.7 * by, high: 1 - by });

export function trip(from: Start, words: Spot[], home: Spot): Trip {
  const legs: Leap[] = [];
  let at = CROUCH;
  let into = 0;
  let last: Spot = from;
  for (const to of [...words, home]) {
    const dives = to === home;
    const top = Math.max(from.y - from.room, Math.min(last.y, to.y) - (dives ? 1.3 : 0.42 + 0.08 * Math.abs(to.x - last.x)));
    const rise = falls(last.y - top);
    const lasts = rise + falls(to.y - top);
    legs.push({ from: last, to, start: at, lasts, up: GRAVITY * rise, turns: dives ? 1 : to.x < last.x - 1 ? -1 : 0 });
    if (dives) into = at + rise + falls(to.y - top - 0.5);
    at += lasts + TOUCH;
    last = to;
  }
  return { from, legs, home, dives: into, ends: at - TOUCH + SETTLE };
}

export interface Pose {
  x: number;
  y: number;
  size: number;
  turn: number;
  wide: number;
  high: number;
  /** By how many degrees the air lifts its leaves. */
  leaf: number;
}

/** It leans into a leap, and back when it lands. */
const lean = (leap: Leap) => (leap.turns ? 0 : LEAN * (Math.sign(leap.to.x - leap.from.x) || 1));

export function berry({ from: { size }, legs, home, ends }: Trip, t: number): Pose {
  const i = legs.findLastIndex((leap) => t >= leap.start);
  const [leap, next] = [legs[i], legs[i + 1]];
  if (!leap && next) {
    const low = Math.sin((Math.PI * t) / CROUCH);
    return { x: next.from.x, y: next.from.y, size, turn: 0 + lean(next) * smooth(t / CROUCH), ...squeezed(0.24 * low), leaf: 0 - 16 * low };
  }
  if (!leap || t >= ends) return { x: home.x, y: home.y, size: 1, turn: 0, ...squeezed(0), leaf: 0 };

  const since = t - leap.start - leap.lasts;
  const { from, to } = leap;
  if (since < 0) {
    const s = t - leap.start;
    const share = s / leap.lasts;
    const down = GRAVITY * s - leap.up;
    // It is long only while it is in the air, and itself when it leaves and lands.
    const free = Math.min(1, share / 0.15, (1 - share) / 0.15);
    return {
      x: mix(from.x, to.x, share),
      y: from.y + (down - leap.up) * (s / 2),
      size: i ? 1 : mix(size, 1, smooth(share)),
      turn: leap.turns ? 360 * leap.turns * smooth(share) : lean(leap) * (1 - 2 * share),
      ...squeezed(-0.16 * free * Math.min(1, Math.abs(down) / 9)),
      leaf: 26 * free * Math.min(1, Math.max(-1, down / 9)),
    };
  }
  if (next) {
    const low = dent(since);
    return { x: to.x, y: to.y + GIVE * low, size: 1, turn: mix(0 - lean(leap), lean(next), smooth(since / TOUCH)), ...squeezed(0.26 * low), leaf: 0 - 20 * low };
  }
  const low = ring(since, 17, 5.5) * calm(since);
  return { x: to.x, y: to.y + 0.2 * low, size: 1, turn: -15 * ring(since, 12, 3.4) * calm(since), ...squeezed(0.36 * low), leaf: 28 * ring(since, 15, 3.4) * calm(since) };
}

export interface Give {
  /** How far the top of a letter is pushed down, and how far the letter is off the ground. */
  press: number;
  lift: number;
  lean: number;
}

export function letter({ legs, home, ends }: Trip, at: Spot, t: number): Give {
  const give = { press: 0, lift: 0, lean: 0 };
  if (t >= ends) return give;
  for (const { to, start, lasts } of legs) {
    const since = t - start - lasts;
    if (since <= 0) break;
    const [aside, below] = [at.x - to.x, at.line - to.line];
    const near = below ? 0 : Math.exp(-((aside / 0.42) ** 2));
    if (to !== home) {
      give.press += GIVE * near * dent(since);
      continue;
    }
    give.press += 0.2 * near * ring(since, 17, 5.5) * calm(since);
    const far = Math.hypot(aside, below);
    const wave = 1.7 * (1 - near) * ring(since - far / SPEED, 14, 6) * calm(since);
    give.lift = (LIFT / (1 + far / 5)) * Math.max(0, wave);
    give.press += 0.1 * Math.max(0, -wave);
    give.lean = 6 * Math.sign(aside) * wave;
  }
  return give;
}

/** How fast each drop goes to the side and up, and how big it is. */
const splash = [
  [-3.4, 5.4, 0.07],
  [-2.2, 8, 0.1],
  [-0.9, 6.4, 0.06],
  [0.6, 9, 0.09],
  [1.7, 6.8, 0.1],
  [2.7, 8.2, 0.07],
  [3.8, 5.6, 0.08],
] as const;

/** The drops of the dive that are in the air, with the number of each. */
export function drops({ legs, home }: Trip, t: number) {
  const dive = legs.at(-1);
  const since = dive ? t - dive.start - dive.lasts : 0;
  if (since <= 0) return [];
  return splash.flatMap(([aside, up, size], n) => {
    const left = (up + Math.sqrt(up * up + GRAVITY)) / GRAVITY - since;
    if (left <= 0) return [];
    return [{ n, x: home.x + aside * since, y: home.y - 0.2 + ((GRAVITY * since) / 2 - up) * since, size: size * Math.min(1, left / 0.1) }];
  });
}
