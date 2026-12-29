import { describe, expect, it } from "vitest";
import { berry, drops, letter, type Spot, type Start, type Trip, trip } from "../src/home/hops.ts";

const TOP = 0.4;
const spot = (x: number, line = 0): Spot => ({ x, y: TOP + line * 1.08, line });
const wide = { words: [1.1, 2.9, 4.7, 6.3, 7.2].map((x) => spot(x)), home: { x: 8.3, y: TOP + 0.15, line: 0 } };
const narrow = { words: [spot(1.9), spot(3.6), spot(5.3), spot(1.8, 1), spot(2.6, 1)], home: { x: 3.7, y: TOP + 1.23, line: 1 } };
const bar: Start = { x: -0.8, y: -1.6, line: 0, size: 0.63, room: 0.15 };

const trips: [string, Trip][] = [
  ["from the bar, on one line", trip(bar, wide.words, wide.home)],
  ["from the bar, on two lines", trip(bar, narrow.words, narrow.home)],
  ["from the bucket, on one line", trip({ ...wide.home, size: 1, room: 2 }, wide.words, wide.home)],
  ["from the bucket, on two lines", trip({ ...narrow.home, size: 1, room: 2 }, narrow.words, narrow.home)],
];
const FRAME = 1 / 240;
const times = (t: Trip) => Array.from({ length: Math.ceil(t.ends / FRAME) + 1 }, (_, i) => i * FRAME);
const lands = (t: Trip) => t.legs.map((leg) => leg.start + leg.lasts);

describe.each(trips)("the berry goes %s", (_, way) => {
  it("leaves from where it sat", () => {
    const { x, y, size } = way.from;
    expect(berry(way, 0)).toEqual({ x, y, size, turn: 0, wide: 1, high: 1, leaf: 0 });
  });

  it("touches the words as they are read, and then the bucket", () => {
    const touched = lands(way).map((t) => berry(way, t));
    expect(lands(way)).toEqual(lands(way).toSorted((a, b) => a - b));
    for (const [i, { to }] of way.legs.entries()) {
      expect(touched[i]?.x).toBeCloseTo(to.x);
      expect(touched[i]?.y).toBeCloseTo(to.y);
    }
  });

  it("does not leave the window", () => {
    const { y, room } = way.from;
    expect(Math.min(...times(way).map((t) => berry(way, t).y))).toBeGreaterThanOrEqual(y - room);
  });

  it("ends as the page has it", () => {
    const { x, y } = way.home;
    for (const t of [way.ends, way.ends + 9]) expect(berry(way, t)).toEqual({ x, y, size: 1, turn: 0, wide: 1, high: 1, leaf: 0 });
    for (const x of [0, 3, way.home.x, 9]) expect(letter(way, spot(x), way.ends)).toEqual({ press: 0, lift: 0, lean: 0 });
    expect(drops(way, way.ends)).toEqual([]);
  });

  it("goes on without a jump", () => {
    const poses = times(way).map((t) => berry(way, t));
    for (const [i, now] of poses.slice(1).entries()) {
      const was = poses[i] ?? now;
      expect(Math.hypot(now.x - was.x, now.y - was.y)).toBeLessThan(0.16);
      expect(Math.abs(now.high - was.high) + Math.abs(now.wide - was.wide)).toBeLessThan(0.08);
      expect(Math.abs(((now.turn - was.turn + 540) % 360) - 180)).toBeLessThan(9);
      expect(Math.abs(now.leaf - was.leaf)).toBeLessThan(8);
    }
  });

  it("is over in less than five seconds, so nobody needs a way to stop it", () => {
    expect(way.ends).toBeLessThan(5);
  });
});

describe.each(trips)("the letters, %s", (_, way) => {
  it("give way as far as the berry comes down, and no further", () => {
    for (const [i, { to }] of way.legs.slice(0, -1).entries()) {
      const next = way.legs[i + 1]?.start ?? 0;
      const from = lands(way)[i] ?? 0;
      const mid = (from + next) / 2;
      expect(letter(way, to, mid).press).toBeGreaterThan(0.08);
      for (const t of [from, mid, next]) expect(berry(way, t).y - to.y).toBeCloseTo(letter(way, to, t).press - letter(way, to, from).press, 1);
    }
  });

  it("stand still until something touches them", () => {
    const first = (lands(way)[0] ?? 0) - FRAME;
    for (const x of [0, 2, 5, 8]) expect(letter(way, spot(x), first)).toEqual({ press: 0, lift: 0, lean: 0 });
  });

  it("feel the dive later and less the further away they are", () => {
    const dive = lands(way).at(-1) ?? 0;
    const peaks = [1.2, 3, 6].map((far) => {
      const at = { ...way.home, x: way.home.x - far };
      const seen = times(way)
        .filter((t) => t > dive)
        .map((t) => ({ t, lift: letter(way, at, t).lift }));
      return seen.reduce((a, b) => (b.lift > a.lift ? b : a));
    });
    expect(peaks.map((p) => p.t)).toEqual(peaks.map((p) => p.t).toSorted((a, b) => a - b));
    expect(peaks.map((p) => p.lift)).toEqual(peaks.map((p) => p.lift).toSorted((a, b) => b - a));
    expect(peaks.at(-1)?.lift).toBeGreaterThan(0.03);
  });
});

it("throws drops out of the bucket, and all of them fall", () => {
  const way = trip(bar, wide.words, wide.home);
  const dive = lands(way).at(-1) ?? 0;
  expect(drops(way, dive - FRAME)).toEqual([]);
  const seen = times(way).map((t) => drops(way, t));
  expect(Math.max(...seen.map((d) => d.length))).toBeGreaterThan(4);
  expect(Math.min(...seen.flat().map((d) => d.y))).toBeLessThan(way.home.y - 0.5);
  expect(Math.max(...seen.flat().map((d) => d.y))).toBeLessThan(way.home.y + 0.6);
});
