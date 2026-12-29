import { expect, test } from "vitest";
import { nearest, reach } from "../src/graph.ts";
import { type Links, linked, run } from "../src/run.ts";
import { columns, dice, seeds, single } from "./runs.ts";

const all = (links: Links, i: number): number[] => [i, ...[...linked(links, i)].flatMap((j) => all(links, j))];
const closest = (links: Links, i: number, shows: (i: number) => boolean): number[] => [...linked(links, i)].flatMap((j) => (shows(j) ? [j] : closest(links, j, shows)));
const sorted = (of: number[]) => [...new Set(of)].sort((a, b) => a - b);

test("a chain is everything the links lead to", () => {
  for (const seed of seeds) {
    const roll = dice(seed);
    const { causes, effects, size } = single(roll, 1 + roll(25)).runs[0];
    const i = roll(size);
    for (const links of [causes, effects]) expect([...reach(links, i)].flatMap((on, j) => (on ? [j] : []))).toEqual(sorted(all(links, i)));
  }
});

test("what does not show is passed over", () => {
  for (const seed of seeds) {
    const roll = dice(seed);
    const { causes, effects, size } = single(roll, 1 + roll(25)).runs[0];
    const on = Array.from({ length: size }, () => roll(2) === 0);
    const i = roll(size);
    for (const links of [causes, effects]) expect(nearest(links, i, (j) => on[j])).toEqual(sorted(closest(links, i, (j) => on[j])));
  }
});

test("many ways from one entry to another are gone through once", () => {
  const from = Array.from({ length: 200 }, (_, i) => (i < 2 ? [] : i % 2 ? [2, 3] : [1, 2]));
  const { causes } = run({ ...columns(dice(1), 200), from });
  expect(reach(causes, 199).filter(Boolean)).toHaveLength(199);
  expect(nearest(causes, 199, (i) => i < 2)).toEqual([0, 1]);
});
