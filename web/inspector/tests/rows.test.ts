import { expect, test } from "vitest";
import { type Filter, lines, shown, VIOLATION } from "../src/rows.ts";
import { model, shared } from "../src/run.ts";
import { dice, page, pair, seeds, single } from "./runs.ts";

const everything: Filter = { routine: true, classes: new Set(), lanes: new Set(), find: "", keep: -1 };
const m = model(page("page"));
const [r] = m.runs;
const texts = (f: Partial<Filter>) => [...shown(m, { ...everything, ...f })].map((row) => r.text[m.entries[0][row]]);

test("all of it", () => {
  expect(texts({})).toEqual(r.text);
  for (const seed of seeds) {
    const two = pair(dice(seed));
    expect(shown(two, everything)).toHaveLength(two.size);
  }
});

test("without routine entries, classes or lanes", () => {
  expect(texts({ routine: false })).toEqual(r.text.filter((_, i) => !r.routine[i]));
  const ack = m.classes.findIndex(([id]) => id === "ack");
  expect(texts({ classes: new Set([ack]) })).toEqual(r.text.filter((_, i) => r.class[i] !== ack));
  const store = r.lanes.indexOf("store");
  expect(texts({ lanes: new Set(["store"]) })).toEqual(r.text.filter((_, i) => r.lane[i] !== store));
});

test("a violation always shows, but for a search", () => {
  const violation = r.text[r.class.indexOf(VIOLATION)];
  expect(texts({ routine: false, classes: new Set(m.classes.keys()), lanes: new Set(r.lanes) })).toEqual([violation]);
  expect(texts({ find: "is committed" })).not.toContain(violation);
});

test("a search looks for every word in the lane, the text and the trace", () => {
  expect(texts({ find: "PRODUCER-0 committed" })).toEqual(r.text.filter((t, i) => r.lanes[r.lane[i]] === "producer-0" && t.includes("committed")));
  expect(texts({ find: "outcome=ok gen=2 kind=append" })).toHaveLength(1);
  expect(texts({ find: "INV=inv-10" })).toHaveLength(1);
  expect(texts({ find: "  " })).toEqual(r.text);
  expect(texts({ find: "nowhere to be found" })).toEqual([]);
});

test("a chain alone, and a row that stays whatever is left out", () => {
  const only = [Uint8Array.from(r.text, (_, i) => Number(i % 5 === 0))];
  expect(texts({ only })).toEqual(r.text.filter((_, i) => i % 5 === 0));
  expect(texts({ only, keep: 1, find: "nowhere" })).toEqual([r.text[1]]);
});

test("a run by itself folds nothing", () => {
  for (const seed of seeds) {
    const one = single(dice(seed));
    const rows = shown(one, { ...everything, routine: false });
    expect(lines(one, rows, new Set())).toEqual([...rows].map((row) => ({ row })));
  }
});

test("two runs fold what they share, but for three rows around each difference", () => {
  let folded = 0;
  for (const seed of seeds) {
    const roll = dice(seed);
    const two = pair(roll);
    const rows = shown(two, { ...everything, routine: roll(2) === 0 });
    const out = lines(two, rows, new Set());
    expect(out.flatMap((l) => ("row" in l ? [l.row] : [...l.rows]))).toEqual([...rows]);
    const differs = [...rows].flatMap((row, k) => (shared(two, row) ? [] : [k]));
    for (const l of out) {
      const ks = "row" in l ? [rows.indexOf(l.row)] : [...l.rows].map((row) => rows.indexOf(row));
      const far = Math.min(...ks.flatMap((k) => differs.map((d) => Math.abs(d - k))));
      if ("row" in l) continue;
      folded++;
      expect(l.fold).toBe(l.rows[0]);
      expect(l.rows.length).toBeGreaterThan(1);
      expect(far).toBeGreaterThan(3);
      // Asked to, it opens.
      expect(lines(two, rows, new Set([l.rows[1]])).filter((x) => "fold" in x)).toHaveLength(out.filter((x) => "fold" in x).length - 1);
    }
    // Only a single row is not worth a fold.
    const near = new Set(differs.flatMap((d) => [-3, -2, -1, 0, 1, 2, 3].map((by) => d + by)));
    for (const [k, row] of rows.entries()) {
      if (near.has(k) || !out.some((l) => "row" in l && l.row === row)) continue;
      expect([near.has(k - 1) || k === 0, near.has(k + 1) || k === rows.length - 1]).toEqual([true, true]);
    }
  }
  expect(folded).toBeGreaterThan(100);
});
