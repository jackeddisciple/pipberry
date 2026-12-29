import type { Model } from "./run.ts";

/** Rows an even distance apart, or where their times put them. `zoom` is pixels for a row, or for a second. */
export interface Scale {
  by: "row" | "time";
  zoom: number;
}

export const PAD = 20;
const WIDEST = 56;
const LONGEST = 8_000_000; // Browsers draw nothing much wider.

/** Where a run's entries are across, for the rows that show. A row it has no entry in is where the one before is. */
export function places(m: Model, rows: Int32Array, side: number, scale: Scale): Float64Array {
  const { at } = m.runs[side];
  const start = begin(m, rows);
  let last = PAD;
  return Float64Array.from(rows, (row, k) => {
    const i = m.entries[side][row];
    if (scale.by === "row") return PAD + k * scale.zoom;
    if (i >= 0) last = PAD + ((at[i] - start) / 1e9) * scale.zoom;
    return last;
  });
}

function begin(m: Model, rows: Int32Array): number {
  return edge(m, rows, 0, 1, Math.min);
}

/** The first or last time any run has. */
function edge(m: Model, rows: Int32Array, from: number, step: number, pick: (...of: number[]) => number): number {
  const found = m.runs.flatMap((r, side) => {
    for (let k = from; k >= 0 && k < rows.length; k += step) {
      const i = m.entries[side][rows[k]];
      if (i >= 0) return [r.at[i]];
    }
    return [];
  });
  return found.length ? pick(...found) : 0;
}

/** How long the rows take, in seconds. */
export const span = (m: Model, rows: Int32Array): number => (edge(m, rows, rows.length - 1, -1, Math.max) - begin(m, rows)) / 1e9;

/** The least zoom, at which all rows just fit, and the most. */
export function limits(m: Model, rows: Int32Array, by: Scale["by"], width: number): [least: number, most: number] {
  const room = Math.max(width - 2 * PAD, 1);
  const long = by === "row" ? Math.max(rows.length - 1, 1) : span(m, rows) || 1;
  const least = room / long;
  return by === "row" ? [Math.min(least, WIDEST), WIDEST] : [least, LONGEST / long];
}

/** The first place that is not left of x. */
export function firstFrom(xs: Float64Array, x: number): number {
  let low = 0;
  let high = xs.length;
  while (low < high) {
    const mid = (low + high) >> 1;
    if (xs[mid] < x) low = mid + 1;
    else high = mid;
  }
  return low;
}

export interface Tick {
  x: number;
  label: string;
}

const APART = 110;

/** Times to write above what a run has between two places. */
export function ticks(m: Model, rows: Int32Array, side: number, scale: Scale, from: number, to: number): Tick[] {
  const out: Tick[] = [];
  if (rows.length === 0) return out;
  if (scale.by === "row") {
    // One a stretch of so many rows, where the run has the first entry of the stretch's first half.
    const every = Math.max(1, Math.ceil(APART / scale.zoom));
    for (let start = Math.max(0, Math.floor((from - PAD) / scale.zoom / every)) * every; start < rows.length && PAD + start * scale.zoom <= to; start += every) {
      for (let k = start; k < start + Math.max(1, every / 2) && k < rows.length; k++) {
        const i = m.entries[side][rows[k]];
        if (i < 0) continue;
        out.push({ x: PAD + k * scale.zoom, label: (m.runs[side].at[i] / 1e9).toFixed(3) });
        break;
      }
    }
    return out;
  }
  const start = begin(m, rows) / 1e9;
  const least = APART / scale.zoom;
  const exponent = Math.floor(Math.log10(least));
  const times = [1, 2, 5].find((n) => n * 10 ** exponent >= least) ?? 10;
  const step = times * 10 ** exponent;
  const digits = Math.max(0, -exponent - Number(times === 10));
  for (let n = Math.ceil((start + Math.max(0, from - PAD) / scale.zoom) / step - 1e-9); ; n++) {
    const x = PAD + (n * step - start) * scale.zoom;
    if (x > to) return out;
    out.push({ x, label: (n * step).toFixed(digits) });
  }
}
