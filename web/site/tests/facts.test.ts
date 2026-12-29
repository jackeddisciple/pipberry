import { describe, expect, test } from "vitest";
import { bugs, damage, facts, quote, release, rows, spend } from "../src/facts.ts";

describe("numbers come from the page that proves them", () => {
  test("and a page that no longer says it fails the build", () => {
    expect(quote("docs/evidence/campaigns.md", /No seed of ([\d,]+) broke/)).toMatch(/^[\d,]+$/);
    expect(() => quote("docs/evidence/campaigns.md", /No seed of (\w+) pigs/)).toThrow("docs/evidence/campaigns.md no longer says");
  });

  test("and lead to it", () => {
    for (const { href } of Object.values(facts)) expect(href).toMatch(/^\/pipberry\/[a-z0-9/-]+\/(#[a-z0-9-]+)?$/);
  });
});

describe("tables", () => {
  test("are read by the names of their columns", () => {
    const text = "| A | B |\n|---|---:|\n| `x` | 1 |\n| y \\| z | 2 |\n\n| A | C |\n|---|---|\n| no | 3 |\n";
    expect(rows(text, "| A | B |")).toEqual([
      { A: "`x`", B: "1" },
      { A: "y | z", B: "2" },
    ]);
    expect(() => rows(text, "| B |")).toThrow("no table");
  });
});

describe("the bugs that were planted", () => {
  test("are all there, each with what is left of it", () => {
    expect(bugs).toHaveLength(28);
    expect(new Set(bugs.map((b) => b.name)).size).toBe(28);
    for (const b of bugs) {
      expect(b.href).toBe(`/pipberry/counterexamples/${b.name}.html`);
      expect(b.beside).toBe(`/pipberry/counterexamples/${b.name}-side-by-side.html`);
      expect(b.breaks).toMatch(/^INV-\d\d$/);
      expect(b.rule.length).toBeGreaterThan(10);
      expect(b.left).toBeGreaterThan(0);
      expect(b.left).toBeLessThan(b.events);
      expect(b.median).toBeGreaterThan(0);
    }
  });
});

test("kinds of damage are counted, not claimed", () => {
  expect(damage).toBe(71);
});

describe("what a month costs", () => {
  test("is the table of the cost page", () => {
    expect(spend.flushes).toEqual(["25ms", "50ms", "100ms", "250ms", "500ms", "1s"]);
    expect(spend.groups).toEqual([64, 16, 4, 1]);
    expect(spend.dollars["250ms"]).toEqual([3370, 881, 259, 104]);
    for (const row of Object.values(spend.dollars)) expect(row).toEqual([...row].sort((a, b) => b - a));
  });
});

test("the newest release is the first of the changelog", () => {
  expect(release).toMatch(/^\d+\.\d+\.\d+$/);
});
