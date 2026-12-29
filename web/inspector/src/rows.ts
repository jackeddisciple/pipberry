import { type Model, shared } from "./run.ts";

/** The first class. Filters by class and lane leave it in. */
export const VIOLATION = 0;

export interface Filter {
  routine: boolean;
  /** Classes and lanes that are switched off. */
  classes: ReadonlySet<number>;
  lanes: ReadonlySet<string>;
  find: string;
  /** For each run the entries that are left in, if not all are. */
  only?: Uint8Array[] | undefined;
  /** A row that shows whatever the rest says. */
  keep: number;
}

/** The rows that show, in order. */
export function shown(m: Model, f: Filter): Int32Array {
  const words = f.find.toLowerCase().split(/\s+/).filter(Boolean);
  const lanes = m.runs.map((r) => Uint8Array.from(r.lanes, (l) => Number(f.lanes.has(l))));
  const passes = (side: number, i: number): boolean => {
    const r = m.runs[side];
    if (i < 0 || (f.only && !f.only[side][i])) return false;
    const off = (r.routine[i] && !f.routine) || f.classes.has(r.class[i]) || lanes[side][r.lane[i]];
    if (off && r.class[i] !== VIOLATION) return false;
    if (words.length === 0) return true;
    const all = `${r.lanes[r.lane[i]]} ${r.text[i]} ${r.raw[i]}`.toLowerCase();
    return words.every((w) => all.includes(w));
  };
  const out: number[] = [];
  for (let row = 0; row < m.size; row++) {
    if (row === f.keep || m.entries.some((e, side) => passes(side, e[row]))) out.push(row);
  }
  return Int32Array.from(out);
}

/** A row, or a stretch that both runs share, folded into one line. */
export type Line = { row: number } | { fold: number; rows: Int32Array };

/** How many shared rows show around each difference. */
const CONTEXT = 3;

/** Folds what two runs share, but for what is next to a difference, and stretches with a row in `open`. */
export function lines(m: Model, rows: Int32Array, open: ReadonlySet<number>): Line[] {
  const out: Line[] = [];
  const show = (from: number, to: number) => {
    for (let i = from; i < to; i++) out.push({ row: rows[i] });
  };
  for (let i = 0; i < rows.length; ) {
    let end = i;
    while (m.runs.length > 1 && end < rows.length && shared(m, rows[end])) end++;
    const from = i === 0 ? 0 : i + CONTEXT;
    const to = end === rows.length ? end : end - CONTEXT;
    const inside = rows.subarray(from, Math.max(from, to));
    end = Math.max(end, i + 1);
    if (inside.length < 2 || inside.some((row) => open.has(row))) show(i, end);
    else {
      show(i, from);
      out.push({ fold: inside[0], rows: inside });
      show(to, end);
    }
    i = end;
  }
  return out;
}
