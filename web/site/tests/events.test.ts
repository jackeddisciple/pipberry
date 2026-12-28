import { describe, expect, test } from "vitest";
import { pace } from "../src/home/pace.ts";
import { after, before, event, lasts, readers, type Step, writers } from "../src/islands/events.ts";

const turns = Array.from({ length: 24 }, (_, i) => i);
const from = (step: Step): Step[] => {
  const next = after(step);
  return next ? [step, ...from(next)] : [step];
};

describe("the story of the events", () => {
  test("nobody hears of an event before the bucket has it", () => {
    const steps = from("written");
    expect(steps.indexOf("stored")).toBeLessThan(steps.indexOf("committed"));
    expect(steps.indexOf("committed")).toBeLessThan(steps.indexOf("read"));
    expect(steps.at(-1)).toBe("done");
  });

  test("whatever begins comes to an end soon", () => {
    for (const step of ["written", "lost"] as const) expect(from(step).reduce((ms, s) => ms + lasts(s), 0)).toBeLessThan(3500);
  });

  test("before anything moves, everybody wrote something, without a gap", () => {
    expect(before.map((e) => (before[0]?.n ?? 0) - e.n)).toEqual([...before.keys()]);
    expect(new Set(before.map((e) => e.from))).toEqual(new Set(writers.keys()));
    for (const [i, e] of before.slice(1).entries()) expect((e.from + 1) % writers.length).toBe(before[i]?.from);
  });

  test("an order is paid with what it costs", () => {
    for (const turn of turns) {
      expect(event(1, 1, turn).about).toBe(event(0, 0, turn).about);
      expect(event(1, 1, turn).leads.at(-1)).toBe(`+${event(0, 0, turn).about}`);
    }
  });

  test("nobody writes the same twice in a row", () => {
    for (const i of writers.keys()) for (const turn of turns) expect(event(1, i, turn + 1).short).not.toBe(event(0, i, turn).short);
  });

  test("what is said fits where it is shown", () => {
    for (const e of turns.flatMap((turn) => [...writers.keys()].map((i) => event(0, i, turn)))) {
      expect(e.leads).toHaveLength(readers.length);
      expect(`${e.what} ${e.about}`.length).toBeLessThanOrEqual(24);
      for (const says of [e.short, ...e.leads]) expect(says.length).toBeLessThanOrEqual(15);
    }
  });
});

describe("the clock of the finish", () => {
  const time = pace(-3, 19.8, 47);
  const at = Array.from({ length: 101 }, (_, i) => time(i / 100));

  test("goes from one end to the other, and never back", () => {
    expect(at[0]).toBeCloseTo(-3);
    expect(at[100]).toBeCloseTo(47);
    for (let i = 1; i < at.length; i++) expect(at[i]).toBeGreaterThan(at[i - 1] ?? 0);
  });

  test("is slowest where it matters", () => {
    const steps = at.slice(1).map((ms, i) => ms - (at[i] ?? 0));
    const slowest = steps.indexOf(Math.min(...steps));
    expect(Math.abs((at[slowest] ?? 0) - 19.8)).toBeLessThan(0.1);
    expect(Math.max(...steps) / Math.min(...steps)).toBeGreaterThan(50);
  });
});
