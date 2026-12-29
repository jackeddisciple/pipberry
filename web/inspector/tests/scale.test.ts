import { expect, test } from "vitest";
import { shown } from "../src/rows.ts";
import type { Model } from "../src/run.ts";
import { firstFrom, limits, PAD, places, type Scale, span, ticks } from "../src/scale.ts";
import { dice, pair, seeds, single } from "./runs.ts";

const WIDTH = 900;

/** Runs of any shape at any zoom that goes. */
function* cases(): Generator<{ m: Model; rows: Int32Array; scale: Scale; roll: (n: number) => number }> {
  for (const seed of seeds) {
    const roll = dice(seed);
    const m = seed < 3 ? single(roll, seed) : roll(2) ? pair(roll) : single(roll, roll(500));
    const rows = shown(m, { routine: roll(2) === 0, classes: new Set(), lanes: new Set(), find: "", keep: -1 });
    for (const by of ["row", "time"] as const) {
      const [least, most] = limits(m, rows, by, WIDTH);
      yield { m, rows, roll, scale: { by, zoom: least * (most / least) ** (roll(11) / 10) } };
    }
  }
}

test("at the least zoom all of it is in sight", () => {
  for (const { m, rows, scale } of cases()) {
    const [least, most] = limits(m, rows, scale.by, WIDTH);
    expect(least).toBeGreaterThan(0);
    expect(most).toBeGreaterThanOrEqual(least);
    const end = Math.max(PAD, ...m.runs.flatMap((_, side) => [...places(m, rows, side, { ...scale, zoom: least })]));
    if (scale.by === "time" ? span(m, rows) > 0 : least < most) expect(end).toBeCloseTo(WIDTH - PAD);
    else expect(end).toBeLessThanOrEqual(WIDTH - PAD);
  }
});

test("entries are in order, a step apart or where their time is", () => {
  for (const { m, rows, scale } of cases()) {
    const start = Math.min(...m.runs.map((r, side) => r.at[[...rows].map((row) => m.entries[side][row]).find((i) => i >= 0) ?? -1] ?? Number.POSITIVE_INFINITY));
    for (const [side, r] of m.runs.entries()) {
      const xs = places(m, rows, side, scale);
      expect([...xs]).toEqual([...xs].sort((a, b) => a - b));
      rows.forEach((row, k) => {
        const i = m.entries[side][row];
        if (scale.by === "row") expect(xs[k]).toBe(PAD + k * scale.zoom);
        else if (i >= 0) expect(xs[k]).toBeCloseTo(PAD + ((r.at[i] - start) / 1e9) * scale.zoom, 3);
      });
    }
  }
});

test("the first place from somewhere on", () => {
  for (const { m, rows, scale, roll } of cases()) {
    const xs = places(m, rows, 0, scale);
    const x = roll(2 * WIDTH) - 100;
    const k = [...xs].findIndex((at) => at >= x);
    expect(firstFrom(xs, x)).toBe(k < 0 ? xs.length : k);
  }
});

test("a ruler says when, with room between, and stays put as it scrolls", () => {
  for (const { m, rows, scale, roll } of cases()) {
    const side = roll(m.runs.length);
    const xs = places(m, rows, side, scale);
    const end = (xs.at(-1) ?? 0) + PAD;
    const from = roll(Math.ceil(Math.min(end, 1e9)));
    const out = ticks(m, rows, side, scale, from, from + WIDTH);
    expect(out.length).toBeLessThan(20);
    const apart = scale.by === "row" && m.runs.length > 1 ? 54.9 : 109.9;
    out.slice(1).forEach((t, n) => void expect(t.x - out[n].x).toBeGreaterThan(apart));
    if (m.runs.length === 1 && from + 300 < end) expect(out.some((t) => t.x >= from && t.x < from + 300)).toBe(true);
    for (const t of out) {
      expect(t.x).toBeLessThanOrEqual(from + WIDTH + 55);
      if (scale.by === "row") {
        const i = m.entries[side][rows[Math.round((t.x - PAD) / scale.zoom)]];
        expect(i).toBeGreaterThanOrEqual(0);
        expect(t.label).toBe((m.runs[side].at[i] / 1e9).toFixed(3));
      } else {
        const start = Number(t.label) - (t.x - PAD) / scale.zoom;
        expect(Math.abs(start - Number(out[0].label) + (out[0].x - PAD) / scale.zoom)).toBeLessThan(1e-6 + 1 / scale.zoom);
      }
    }
    // A little further on, those that are still in sight are where they were.
    const inside = (all: typeof out) => all.filter((t) => t.x > from + 200 && t.x < from + 700);
    expect(inside(ticks(m, rows, side, scale, from + 40, from + 40 + WIDTH))).toEqual(inside(out));
  }
});

test("a long time is not wider than browsers draw", () => {
  for (const { m, rows } of cases()) {
    const [, most] = limits(m, rows, "time", WIDTH);
    if (span(m, rows)) expect(most * span(m, rows)).toBeLessThan(9e6);
  }
});
