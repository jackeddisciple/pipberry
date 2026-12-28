import { readFileSync } from "node:fs";
import { join } from "node:path";
import { root } from "./docs.ts";

/** The recording on the front page, and where in it each part of its script begins. */
export const cast = readFileSync(join(root, "web/site/public/demo.cast"), "utf8");
export const script = readFileSync(join(root, "scripts/demo.sh"), "utf8");

export interface Chapter {
  name: string;
  says: string;
  at: number;
}

const names = ["Break it", "Find it", "Replay it", "Shrink it", "Read it", "Audit it", "Fix it", "Compare it", "Prove it"];

/** All that was printed, with the second at which every character came. */
export function printed(cast: string): { text: string; at: number[]; lasts: number } {
  let now = 0;
  let text = "";
  const at: number[] = [];
  for (const line of cast.trim().split("\n").slice(1)) {
    const [wait, kind, data] = JSON.parse(line) as [number, string, string];
    now += wait;
    if (kind !== "o") continue;
    // biome-ignore lint/suspicious/noControlCharactersInRegex: escape sequences are what goes.
    const seen = data.replace(/\u001b\[[\d;]*[A-Za-z]/g, "");
    text += seen;
    for (const _ of seen) at.push(now);
  }
  return { text, at, lasts: now };
}

/** What the minimizer made of the run in the recording. */
export function shrunk(cast: string) {
  const { text } = printed(cast);
  return ["events", "faults", "nodes", "virtual"].map((name) => {
    const [, before, after] = new RegExp(`^${name} +(\\S+) +(\\S+)`, "m").exec(text) ?? [];
    if (!before || !after) throw new Error(`the recording does not say how many ${name} were left`);
    return { name, before, after };
  });
}

export const sayings = (script: string) => [...script.matchAll(/^say '(.+)'$/gm)].map((m) => m[1] ?? "");

export function chapters(cast: string, script: string): Chapter[] {
  const { text, at } = printed(cast);
  const says = sayings(script);
  let from = 0;
  return names.map((name, i) => {
    const found = text.indexOf(`# ${says[i]}`, from);
    if (found < 0) throw new Error(`the recording does not say "${says[i]}"`);
    from = found;
    return { name, says: says[i] ?? "", at: Math.floor((at[found] ?? 0) * 10) / 10 };
  });
}
