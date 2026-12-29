import { readFileSync } from "node:fs";
import { type Columns, type Model, model, type PageData } from "../src/run.ts";

/** What pipberry writes: the same files its own tests hold it to. */
export const page = (name: "page" | "page_diff"): PageData => JSON.parse(readFileSync(new URL(`../../../internal/inspect/testdata/${name}.json`, import.meta.url), "utf8"));

/** Numbers below n that are the same with every run of the tests. */
export function dice(seed: number): (n: number) => number {
  let s = seed;
  return (n) => {
    s = (s + 0x6d2b79f5) | 0;
    let t = Math.imul(s ^ (s >>> 15), 1 | s);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
}

const classes = page("page").classes;

/** A run of any shape: entries at odd distances, each after some of those before it. */
export function columns(roll: (n: number) => number, size: number): Columns {
  const of = <T>(make: (i: number) => T) => Array.from({ length: size }, (_, i) => make(i));
  return {
    name: `run ${roll(100)}`,
    lines: 3 * size,
    lanes: ["agent-a", "agent-b", "store", "check"],
    at: of(() => (roll(3) ? roll(5_000_000) : 0)),
    lane: of(() => roll(4)),
    class: of(() => (roll(20) ? 1 + roll(classes.length - 1) : 0)).join(""),
    routine: of(() => Number(roll(3) === 0)).join(""),
    text: of(() => `word${roll(9)} thing${roll(9)}`),
    line: of(() => 1 + roll(3)),
    from: of((i) => (i ? [...new Set(Array.from({ length: roll(3) }, () => 1 + roll(Math.min(i, 12))))] : [])),
    raw: of(() => `ev n=${roll(50)}`),
  };
}

/** Two runs that share some stretches. */
export function pair(roll: (n: number) => number): Model {
  const [a, b] = [roll(60), roll(60)];
  const same: [number, number, number][] = [];
  for (let [i, j] = [roll(4), roll(4)]; i < a && j < b; ) {
    const n = Math.min(1 + roll(12), a - i, b - j);
    same.push([i, j, n]);
    i += n + roll(4);
    j += n + 1 + roll(4);
  }
  return model({ classes, all: false, runs: [columns(roll, a), columns(roll, b)], same });
}

export const single = (roll: (n: number) => number, size = roll(80)): Model => model({ classes, all: false, runs: [columns(roll, size)] });

export const seeds = Array.from({ length: 200 }, (_, i) => i);
