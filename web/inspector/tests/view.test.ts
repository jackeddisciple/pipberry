import { expect, test } from "vitest";
import { nearest } from "../src/graph.ts";
import { model } from "../src/run.ts";
import { look, rowOf, visible } from "../src/view.ts";
import { dice, page, pair, seeds } from "./runs.ts";

const filter = { routine: false, classes: new Set<number>(), lanes: new Set<string>(), find: "" };
const at = { ...filter, keep: -1 };

test("a violation lights what led to it", () => {
  const m = model(page("page"));
  const [r] = m.runs;
  const chosen = { side: 0, i: r.class.indexOf(0) };
  const view = look(m, at, chosen, new Set());
  const lit = [...view.lit[0]].flatMap((on, i) => (on ? [i] : []));
  expect(lit).toContain(chosen.i);
  expect(lit.length).toBeLessThan(r.size / 2);
  const near = view.links.filter((l) => l.near).map((l) => r.text[l.effect === chosen.i ? l.cause : l.effect]);
  expect(near).toEqual(["gc delete segment agent-a-1…N8KVFN: ok"]);
  // Links lead between entries that show, all in the chain.
  const shows = visible(view);
  for (const l of view.links) for (const i of [l.cause, l.effect]) expect([shows(0, i), lit.includes(i)]).toEqual([true, true]);
});

test("a run that has nothing like the chosen entry stays as bright as it was", () => {
  const m = model(page("page_diff"));
  const view = look(m, at, { side: 0, i: m.runs[0].class.indexOf(0) }, new Set());
  expect(view.lit[0].every(Boolean)).toBe(false);
  expect(view.lit[1].every(Boolean)).toBe(true);
  expect(view.links.every((l) => l.side === 0)).toBe(true);
});

test("a chain alone brings nothing of a run that has none", () => {
  const m = model(page("page_diff"));
  const chosen = { side: 0, i: m.runs[0].class.indexOf(0) };
  const { chain } = look(m, at, chosen, new Set());
  expect(chain[1].some(Boolean)).toBe(false);
  const only = look(m, { ...at, routine: true, only: chain }, chosen, new Set());
  expect([...only.rows].map((row) => m.entries[0][row])).toEqual([...chain[0]].flatMap((on, i) => (on ? [i] : [])));
  expect(only.rows.length).toBeGreaterThan(3);
});

test("the chosen row shows whatever is switched off, with a chain in every run that has it", () => {
  for (const seed of seeds) {
    const roll = dice(seed);
    const m = pair(roll);
    const side = roll(2);
    const { size } = m.runs[side];
    if (!size) continue;
    const chosen = { side, i: roll(size) };
    const view = look(m, { ...at, classes: new Set([roll(9), roll(9)]) }, chosen, new Set());
    const row = rowOf(m, chosen);
    expect(view.rows).toContain(row);
    const shows = visible(view);
    m.runs.forEach((r, s) => {
      const i = m.entries[s][row];
      const near = view.links.filter((l) => l.side === s && l.near);
      const want = i < 0 ? [] : [...nearest(r.causes, i, (j) => shows(s, j)).map((j) => [j, i]), ...nearest(r.effects, i, (j) => shows(s, j)).map((j) => [i, j])];
      expect(near.map((l) => [l.cause, l.effect]).sort()).toEqual(want.sort());
      if (near.length) expect(view.lit[s][i]).toBe(1);
      else expect(view.lit[s].every(Boolean)).toBe(true);
    });
  }
});
