import { type Links, linked } from "./run.ts";

/** An entry and everything the links lead to from it, marked. */
export function reach(links: Links, from: number): Uint8Array {
  const seen = new Uint8Array(links.start.length - 1);
  const todo = [from];
  for (let i = todo.pop(); i !== undefined; i = todo.pop()) {
    if (seen[i]) continue;
    seen[i] = 1;
    todo.push(...linked(links, i));
  }
  return seen;
}

/** The nearest entries the links lead to that show, past those that do not, in order. */
export function nearest(links: Links, from: number, shows: (i: number) => boolean): number[] {
  const found = new Set<number>();
  const seen = new Set([from]);
  const todo = [from];
  for (let i = todo.pop(); i !== undefined; i = todo.pop()) {
    for (const next of linked(links, i)) {
      if (seen.has(next)) continue;
      seen.add(next);
      if (shows(next)) found.add(next);
      else todo.push(next);
    }
  }
  return [...found].sort((a, b) => a - b);
}
