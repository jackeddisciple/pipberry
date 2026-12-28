import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { expect, it } from "vitest";
import { check } from "../tools/links.ts";

function site(pages: Record<string, string>): string {
  const dir = mkdtempSync(join(tmpdir(), "site-"));
  for (const [name, html] of Object.entries(pages)) {
    mkdirSync(dirname(join(dir, name)), { recursive: true });
    writeFileSync(join(dir, name), html);
  }
  return dir;
}

it("follows what is there", () => {
  const dir = site({
    "index.html":
      '<a href="/pipberry/cli/#use">a</a><a href="cli/">b</a><img src="/pipberry/a.svg"><a href="https://example.com/x">c</a><a href="#top" id="top">d</a><a href="mailto:x@example.com">e</a>',
    "cli/index.html": '<h2 id="use">Use</h2><a href="../">up</a>',
    "a.svg": "<svg/>",
  });
  expect(check(dir)).toEqual({ pages: 2, links: 5, broken: [] });
});

it.each([
  ['<a href="/pipberry/gone/">a</a>', "index.html: /pipberry/gone/ is not there"],
  ['<a href="/pipberry/cli/#nope">a</a>', "index.html: /pipberry/cli/#nope has no such heading"],
  ['<a href="/cli/">a</a>', "index.html: /cli/ is outside /pipberry/"],
  ['<img src="gone.svg">', "index.html: gone.svg is not there"],
  [
    '<a href="https://github.com/jackeddisciple/pipberry/blob/main/gone.md">a</a>',
    "index.html: https://github.com/jackeddisciple/pipberry/blob/main/gone.md is not in the repository",
  ],
])("finds %s", (html, want) => {
  expect(check(site({ "index.html": html, "cli/index.html": "" })).broken).toEqual([want]);
});

it("knows that the 404 page stands for every address that is not there", () => {
  const canonical = '<link rel="canonical" href="https://jackeddisciple.github.io/pipberry/404/">';
  expect(check(site({ "404.html": canonical })).broken).toEqual([]);
  expect(check(site({ "index.html": canonical })).broken).toHaveLength(1);
});

it("reads escaped addresses", () => {
  expect(check(site({ "index.html": '<a href="/pipberry/a&#38;b/">a</a>', "a&b/index.html": "" })).broken).toEqual([]);
});
