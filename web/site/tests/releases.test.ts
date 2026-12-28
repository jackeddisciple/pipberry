import { readFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "vitest";
import { files, page, root } from "../src/docs.ts";
import { day, releases } from "../src/releases.ts";

const read = (file: string) => readFileSync(join(root, file), "utf8");
const notes = files().filter((f) => f.startsWith("docs/releases/"));

test("every version has notes and an entry in the changelog", () => {
  const entries = [...read("CHANGELOG.md").matchAll(/^## \[(.+?)\]/gm)].map(([, version]) => `docs/releases/v${version}.md`);
  expect([...notes].sort()).toEqual([...entries].sort());
  expect(releases.map((r) => `docs/${r.id}.md`)).toEqual(entries);
});

test("the newest comes first", () => {
  const versions = releases.map((r) => r.version);
  expect(versions).toEqual([...versions].sort((a, b) => b.localeCompare(a, "en", { numeric: true })));
  const dates = releases.map((r) => r.date);
  expect(dates).toEqual([...dates].sort().reverse());
});

test("nothing is called unreleased", () => {
  for (const file of ["CHANGELOG.md", ...notes]) expect(read(file), file).not.toMatch(/unreleased/i);
});

test.each(releases)("v$version has a name, what it brought and who made it", ({ version, name, about, date }) => {
  const text = read(`docs/releases/v${version}.md`);
  expect(text.startsWith(`# v${version}: ${name}\n\n`)).toBe(true);
  expect(text.trimEnd().split("\n").at(-1)).toMatch(/^@[\w-]+$/);
  expect(about.length).toBeGreaterThan(40);
  expect(day(date)).toMatch(/^\d{1,2} [A-Z][a-z]+ \d{4}$/);
});

test("whoever signs the notes can be looked up", () => {
  expect(page("docs/releases/v9.9.9.md", "# v9.9.9: A\n\nText with @somebody in it.\n\n@some-body\n").body.trim()).toBe(
    "Text with @somebody in it.\n\n[@some-body](https://github.com/some-body)",
  );
});
