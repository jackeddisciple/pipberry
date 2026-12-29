import { nearest, reach } from "./graph.ts";
import { type Filter, type Line, lines, shown } from "./rows.ts";
import type { Links, Model } from "./run.ts";

/** An entry: which run, and which of its entries. */
export interface Pick {
  side: number;
  i: number;
}

/** A link between two entries that show: `near` if it starts or ends at the chosen one. */
export interface Link {
  side: number;
  cause: number;
  effect: number;
  near: boolean;
}

/** What the parts of the page draw. */
export interface View {
  m: Model;
  rows: Int32Array;
  lines: Line[];
  chosen: Pick | undefined;
  /** For each run what led to the chosen row and what that led to, itself included. */
  chain: Uint8Array[];
  /** The chain, or all of a run that has none to show. */
  lit: Uint8Array[];
  links: Link[];
}

export const rowOf = (m: Model, p: Pick): number => m.rows[p.side][p.i];

/** What a run has in the chosen row. */
export const beside = (m: Model, chosen: Pick, side: number): number => m.entries[side][rowOf(m, chosen)];

export function look(m: Model, filter: Filter, chosen: Pick | undefined, open: ReadonlySet<number>): View {
  const rows = shown(m, { ...filter, keep: chosen ? rowOf(m, chosen) : -1 });
  const chain = m.runs.map((r) => new Uint8Array(r.size));
  const view: View = { m, rows, lines: lines(m, rows, open), chosen, chain, lit: [...chain], links: [] };
  if (!chosen) return view;
  const shows = visible(view);
  m.runs.forEach((r, side) => {
    const at = beside(m, chosen, side);
    const before = view.links.length;
    const follow = (links: Links, add: (from: number, to: number) => Link) => {
      reach(links, at).forEach((led, i) => {
        if (!led) return;
        chain[side][i] = 1;
        if (shows(side, i)) for (const to of nearest(links, i, (j) => shows(side, j))) view.links.push(add(i, to));
      });
    };
    if (at >= 0) {
      follow(r.causes, (effect, cause) => ({ side, cause, effect, near: effect === at }));
      follow(r.effects, (cause, effect) => ({ side, cause, effect, near: cause === at }));
    }
    if (view.links.length === before) view.lit[side] = new Uint8Array(r.size).fill(1);
  });
  return view;
}

/** Tells whether an entry shows. */
export function visible({ m, rows }: { m: Model; rows: Int32Array }): (side: number, i: number) => boolean {
  const on = new Uint8Array(m.size);
  for (const row of rows) on[row] = 1;
  return (side, i) => on[m.rows[side][i]] === 1;
}
