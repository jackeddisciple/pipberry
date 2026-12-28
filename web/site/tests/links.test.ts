import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { describe, expect, it } from "vitest";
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

describe("Markdown that only GitHub shows", () => {
  const dir = site({ "index.html": '<h2 id="demo">Demo</h2>', "cli/index.html": '<h2 id="configuration">Configuration</h2>' });

  it("is followed into the site and into the repository", () => {
    const text =
      '<a href="docs/cli.md">a</a> [b](docs/cli.md#configuration) [c](LICENSE) [d](docs/adr) [e](#read-it-twice) [f](https://jackeddisciple.github.io/pipberry/#demo) [g](https://example.com) `[h](gone.md)`\n\n## Read `it`, twice\n';
    expect(check(dir, { "README.md": text })).toEqual({ pages: 3, links: 6, broken: [] });
  });

  it.each([
    ["[a](docs/cli.md#nope)", "README.md: /pipberry/cli/#nope has no such heading"],
    ["[a](CONTRIBUTING.md#nope)", "README.md: https://github.com/jackeddisciple/pipberry/blob/main/CONTRIBUTING.md#nope has no such heading"],
    ["[a](#nope)", "README.md: #nope has no such heading"],
    ['<img src="docs/cli.md#nope">', "README.md: /pipberry/cli/#nope has no such heading"],
  ])("is wrong with %s", (text, want) => {
    expect(check(dir, { "README.md": text }).broken).toEqual([want]);
  });

  it("does not lead to files that are not there", () => {
    expect(() => check(dir, { "README.md": "[a](gone.md)" })).toThrow("README.md links to gone.md, which is not there");
  });
});
