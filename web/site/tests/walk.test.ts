import { describe, expect, it } from "vitest";
import { STEP, stride } from "../src/home/walk.ts";
import { leaves, pips } from "../src/logo.ts";

const ways = Array.from({ length: 400 }, (_, i) => (i - 200) * 0.013);

/** The lowest pips, as heights over the line, when the berry leans over its middle. */
function feet({ lean, rise }: { lean: number; rise: number }) {
  const lowest = Math.max(...pips.map((p) => p.cy));
  const turn = (lean * Math.PI) / 180;
  return pips.filter((p) => p.cy === lowest).map((p) => rise - ((p.cx - 50) / 100) * Math.sin(turn));
}

describe("the berry of the logo", () => {
  it("has the parts that its file has", () => {
    expect(leaves).toHaveLength(2);
    expect(pips).toHaveLength(12);
    expect(new Set([...leaves, ...pips].map((p) => p.fill)).size).toBe(3);
    expect(pips.map((p) => p.cy)).toEqual(pips.map((p) => p.cy).toSorted((a, b) => a - b));
  });
});

describe("the berry walks", () => {
  it("on two feet, and one of them is on the line", () => {
    for (const way of ways) {
      const lowest = Math.min(...feet(stride(way, 1)));
      expect(lowest).toBeGreaterThan(-0.001);
      expect(lowest).toBeLessThan(0.05);
    }
  });

  it("from one foot to the other with each step", () => {
    const [left, right] = [stride(STEP / 2, 1).lean, stride(STEP * 1.5, 1).lean];
    expect(left).toBeGreaterThan(5);
    expect(right).toBeLessThan(-5);
    for (const way of ways) expect(stride(way + 2 * STEP, 1).lean).toBeCloseTo(stride(way, 1).lean);
  });

  it("without a jerk", () => {
    for (const way of ways) {
      const [a, b] = [stride(way, 1), stride(way + STEP / 100, 1)];
      expect(Math.abs(a.lean - b.lean)).toBeLessThan(1);
      expect(Math.abs(a.rise - b.rise)).toBeLessThan(0.01);
      expect(Math.abs(a.leaf - b.leaf)).toBeLessThan(2);
    }
  });

  it("and stands upright once nothing moves", () => {
    for (const way of ways) {
      const { lean, rise, leaf } = stride(way, 0);
      expect([Math.abs(lean), Math.abs(rise), Math.abs(leaf)]).toEqual([0, 0, 0]);
    }
  });

  it("leans forward when it has to hurry, and back when it is pulled back, but never falls over", () => {
    expect(stride(0, 5).lean).toBeGreaterThan(stride(0, 1).lean);
    expect(stride(0, -5).lean).toBeLessThan(0);
    for (const pace of [-100, 100]) for (const way of ways) expect(Math.abs(stride(way, pace).lean)).toBeLessThan(32);
  });
});
