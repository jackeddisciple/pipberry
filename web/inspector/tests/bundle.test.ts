import { readdirSync, readFileSync } from "node:fs";
import { expect, test } from "vitest";
import { bundle, dist } from "../tools/bundle.ts";

// Go embeds what is committed, so that nobody needs Node to build pipberry.
test("the committed viewer is the one these sources make: make inspector", async () => {
  const committed = Object.fromEntries(readdirSync(dist).map((name) => [name, readFileSync(dist + name, "utf8")]));
  expect(committed).toEqual(await bundle());
});

test("it fits a page: small, and with nothing that could end a script early or fetch", async () => {
  const { "inspector.js": script, "inspector.css": style } = await bundle();
  expect(script.length + style.length).toBeLessThan(40_000);
  expect(script + style).not.toMatch(/<\/(script|style)|<!--|https?:|url\(|@import|\bfetch\(|XMLHttpRequest|\bimport\(|innerHTML|\beval\(/);
});
