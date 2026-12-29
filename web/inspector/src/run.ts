/** What pipberry writes into a page: runs in columns, with times, lines and causes counted back from the entry they belong to. */
export interface PageData {
  classes: [id: string, name: string][];
  all: boolean;
  runs: Columns[];
  same?: [a: number, b: number, n: number][];
}

export interface Columns {
  name?: string;
  lines: number;
  lanes: string[];
  at: number[];
  lane: number[];
  class: string;
  routine: string;
  text: string[];
  line: number[];
  from: number[][];
  raw: string[];
}

/** For each entry the entries it is linked to: `to` from `start[i]` up to `start[i + 1]`. */
export interface Links {
  start: Int32Array;
  to: Int32Array;
}

export interface Run {
  name: string;
  lines: number;
  lanes: string[];
  size: number;
  at: Float64Array;
  lane: Uint16Array;
  class: Uint8Array;
  routine: Uint8Array;
  text: string[];
  line: Int32Array;
  raw: string[];
  causes: Links;
  effects: Links;
}

/** One run, or two of them lined up. */
export interface Model {
  classes: [id: string, name: string][];
  runs: Run[];
  /** How many rows there are. */
  size: number;
  /** For each run the entry it has in a row, or -1. */
  entries: Int32Array[];
  /** For each run the row an entry is in. */
  rows: Int32Array[];
}

export async function unpack(base64: string): Promise<PageData> {
  const packed = Uint8Array.from(atob(base64), (c) => c.charCodeAt(0));
  return (await new Response(new Blob([packed]).stream().pipeThrough(new DecompressionStream("gzip"))).json()) as PageData;
}

export const linked = (links: Links, i: number): Int32Array => links.to.subarray(links.start[i], links.start[i + 1]);

function link(size: number, pairs: [from: number, to: number][]): Links {
  const start = new Int32Array(size + 1);
  for (const [from] of pairs) start[from + 1] += 1;
  for (let i = 0; i < size; i++) start[i + 1] += start[i];
  const next = start.slice();
  const to = new Int32Array(pairs.length);
  for (const [from, other] of pairs) to[next[from]++] = other;
  return { start, to };
}

function sums<T extends Float64Array | Int32Array>(out: T, steps: number[]): T {
  let sum = 0;
  steps.forEach((step, i) => {
    sum += step;
    out[i] = sum;
  });
  return out;
}

export function run(c: Columns): Run {
  const size = c.at.length;
  const pairs = c.from.flatMap((from, i) => from.map((back): [number, number] => [i, i - back]));
  return {
    name: c.name ?? "",
    lines: c.lines,
    lanes: c.lanes,
    size,
    at: sums(new Float64Array(size), c.at),
    lane: Uint16Array.from(c.lane),
    class: Uint8Array.from(c.class, Number),
    routine: Uint8Array.from(c.routine, Number),
    text: c.text,
    line: sums(new Int32Array(size), c.line),
    raw: c.raw,
    causes: link(size, pairs),
    effects: link(
      size,
      pairs.map(([i, cause]) => [cause, i]),
    ),
  };
}

export function model(data: PageData): Model {
  const runs = data.runs.map(run);
  const entries: number[][] = runs.map(() => []);
  const [a, b] = runs;
  if (a && b) {
    let i = 0;
    let j = 0;
    const alone = (upToA: number, upToB: number) => {
      for (; i < upToA; i++) entries.forEach((e, side) => void e.push(side === 0 ? i : -1));
      for (; j < upToB; j++) entries.forEach((e, side) => void e.push(side === 1 ? j : -1));
    };
    for (const [startA, startB, n] of data.same ?? []) {
      alone(startA, startB);
      for (let k = 0; k < n; k++) entries.forEach((e, side) => void e.push(side === 0 ? i++ : j++));
    }
    alone(a.size, b.size);
  } else if (a) {
    for (let i = 0; i < a.size; i++) entries[0].push(i);
  }
  return {
    classes: data.classes,
    runs,
    size: entries[0]?.length ?? 0,
    entries: entries.map((e) => Int32Array.from(e)),
    rows: entries.map((e, side) => {
      const rows = new Int32Array(runs[side].size);
      e.forEach((entry, row) => {
        if (entry >= 0) rows[entry] = row;
      });
      return rows;
    }),
  };
}

/** Whether all runs have an entry in the row. */
export const shared = (m: Model, row: number): boolean => m.entries.every((e) => e[row] >= 0);
