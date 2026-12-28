import { readdirSync } from "node:fs";
import { expect, it } from "vitest";

// A Mac takes relay.ts and Relay.tsx for the same name, and the compiler then
// leaves one of them out without a word.
it.each(["browser", "films", "src", "tests", "tools"])("no two sources in %s share a name", (dir) => {
  const names = readdirSync(dir, { recursive: true, encoding: "utf8" })
    .filter((f) => /\.tsx?$/.test(f))
    .map((f) => f.replace(/\.tsx?$/, "").toLowerCase());
  expect(names.filter((n, i) => names.indexOf(n) !== i)).toEqual([]);
});
