import { gzipSync } from "node:zlib";
import { expect, test } from "vitest";
import { linked, model, run, shared, unpack } from "../src/run.ts";
import { columns, dice, page, pair, seeds } from "./runs.ts";

test("a page's data comes out as it went in", async () => {
  const data = page("page");
  expect(await unpack(gzipSync(JSON.stringify(data)).toString("base64"))).toEqual(data);
  await expect(unpack("bm90IGd6aXA=")).rejects.toThrow();
});

test("columns become entries", () => {
  const m = model(page("page"));
  const [r] = m.runs;
  expect(m.size).toBe(r.size);
  const i = r.text.indexOf("batch 0 is committed: orders/0 offsets 0..2, says agent-b");
  expect(i).toBeGreaterThan(0);
  expect({ lane: r.lanes[r.lane[i]], class: m.classes[r.class[i]], routine: r.routine[i] }).toEqual({ lane: "producer-0", class: ["ack", "ack"], routine: 0 });
  // What the trace says of it is in the line it names.
  expect(r.raw[i]).toBe("ack agent=agent-b part=orders/0 seq=0 first=0 last=2");
  expect([...r.at]).toEqual([...r.at].sort((a, b) => a - b));
  expect(r.line[r.size - 1]).toBe(r.lines);
});

test("causes and effects are the same links from either end", () => {
  for (const seed of seeds) {
    const c = columns(dice(seed), 40);
    const r = run(c);
    const causes = Array.from({ length: r.size }, (_, i) => [...linked(r.causes, i)]);
    expect(causes).toEqual(c.from.map((from, i) => from.map((back) => i - back)));
    const effects = causes.map((_, i) => causes.flatMap((from, effect) => (from.includes(i) ? [effect] : [])));
    expect(Array.from({ length: r.size }, (_, i) => [...linked(r.effects, i)].sort((a, b) => a - b))).toEqual(effects);
  }
});

test("two runs share the rows of what is the same", () => {
  const m = model(page("page_diff"));
  const [a, b] = m.runs;
  let both = 0;
  for (let row = 0; row < m.size; row++) {
    if (!shared(m, row)) continue;
    both++;
    const [i, j] = m.entries.map((e) => e[row]);
    expect(b.lanes[b.lane[j]]).toBe(a.lanes[a.lane[i]]);
    expect(b.class[j]).toBe(a.class[i]);
  }
  expect(both).toBeGreaterThan(30);
  // The violation is in one run only, and the ack that takes its place in the other.
  expect(m.entries[1][m.rows[0][a.class.indexOf(0)]]).toBe(-1);
  expect(m.entries[0][m.rows[1][b.size - 1]]).toBe(-1);
});

test("every entry has a row of its own, in order", () => {
  for (const seed of seeds) {
    const m = pair(dice(seed));
    m.runs.forEach((r, side) => {
      expect([...m.entries[side]].filter((i) => i >= 0)).toEqual(Array.from({ length: r.size }, (_, i) => i));
      r.at.forEach((_, i) => void expect(m.entries[side][m.rows[side][i]]).toBe(i));
    });
    for (let row = 0; row < m.size; row++) expect(Math.max(...m.entries.map((e) => e[row]))).toBeGreaterThanOrEqual(0);
  }
});
