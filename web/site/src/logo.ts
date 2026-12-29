import file from "../../../assets/pipberry-logo-files/pipberry-icon-on-dark.svg?raw";

const parts = (tag: string) =>
  [...file.matchAll(new RegExp(`<${tag} ([^>]+)/>`, "g"))].map(([, all = ""]) => Object.fromEntries([...all.matchAll(/(\w+)="([^"]+)"/g)].map(([, name, value]) => [name, value])));

/** The parts of the berry as the file of the logo has them, in a square of 100 by 100. The pips come row by row, from above. */
export const leaves = parts("path").map(({ d = "", fill = "" }) => ({ d, fill }));
export const pips = parts("circle").map(({ cx, cy, r, fill = "" }) => ({ cx: Number(cx), cy: Number(cy), r: Number(r), fill }));
