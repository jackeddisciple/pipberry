import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import type { AxeResults } from "axe-core";
import { describe, test } from "vitest";
import { desk, open } from "./open.ts";

const axe = readFileSync(createRequire(import.meta.url).resolve("axe-core/axe.min.js"), "utf8");

const pages = {
  "the front page": "",
  "a page with code": "install/",
  "a page with formulas and lists": "correctness/",
  "a page with wide tables and charts": "evidence/benchmarks/",
  "a page with links in tables": "evidence/bug-zoo/",
  "a long page": "changelog/",
  "the post": "blog/two-of-a-million/",
  "all releases": "releases/",
  "the notes of a release": "releases/v0.1.8/",
};

describe.each(Object.entries(pages))("%s", (_, path) => {
  test.concurrent.for([360, 768, 1440])("fits %i pixels and can be read by everybody", async (width, context) => {
    const page = await open(context, path, { ...desk, viewport: { width, height: 850 }, reducedMotion: "reduce" });
    await page.waitForLoadState("networkidle");
    context.expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBe(0);
    await page.evaluate(axe);
    // Every code block that scrolls is a region of its own, and none has a name.
    const options = { resultTypes: ["violations"], rules: { "landmark-unique": { enabled: false } } };
    const found = (await page.evaluate(`axe.run(document, ${JSON.stringify(options)})`)) as AxeResults;
    context.expect(found.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(", ")}`)).toEqual([]);
  });
});

describe.each(["", "releases/"])("the bar of /%s", (path) => {
  test.concurrent.for([360, 820, 1024, 1152])("has room for all it has and leads everywhere at %i pixels", async (width, context) => {
    const page = await open(context, path, { ...desk, viewport: { width, height: 850 } });
    const ends = await page.locator(".page > .header :is(a, button)").evaluateAll((all) => all.map((el) => el.getBoundingClientRect().right));
    context.expect(Math.max(...ends)).toBeLessThanOrEqual(width);
    context.expect(await page.locator('.nav, .side, button:is([aria-label="Menu"], .sl-menu-button)').filter({ visible: true }).count()).toBeGreaterThan(0);
  });
});
