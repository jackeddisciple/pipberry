import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { files, page, repo, slug } from "../src/docs.ts";

const tree = {
  has: (p: string) =>
    ["docs/formats.md", "docs/cli.md", "docs/operations/README.md", "docs/protocols/commit.md", "docs/evidence/a/b01-1.svg", "examples/pipberry.yaml", "CHANGELOG.md"].includes(p),
  dir: (p: string) => ["profiles", "docs/evidence/a"].includes(p),
};
const body = (file: string, text: string) => page(file, `# T\n\n${text}`, tree).body.trim();

describe("slug", () => {
  it.each([
    ["docs/cli.md", "cli"],
    ["docs/protocols/commit.md", "protocols/commit"],
    ["docs/operations/README.md", "operations"],
    ["docs/adr/003-commit-point.md", "adr/003-commit-point"],
    ["CHANGELOG.md", "changelog"],
  ])("%s is %s", (file, want) => expect(slug(file)).toBe(want));
});

describe("page", () => {
  it("takes the title from the first heading and leaves it out of the body", () => {
    const p = page("docs/cli.md", "# The `CLI`\n\nWhat it does. And more.\n\n## Use\n", tree);
    expect(p).toMatchObject({ id: "cli", title: "The CLI", description: "What it does." });
    expect(p.body).not.toContain("# The");
    expect(p.body).toContain("## Use");
  });

  it("fails without a title", () => expect(() => page("docs/cli.md", "text\n", tree)).toThrow(/docs\/cli.md.*heading/));

  it.each([
    ["docs/cli.md", "[a](formats.md#blocks)", "[a](/pipberry/formats/#blocks)"],
    ["docs/protocols/commit.md", "[a](../formats.md)", "[a](/pipberry/formats/)"],
    ["docs/cli.md", "[a](operations/README.md)", "[a](/pipberry/operations/)"],
    ["docs/cli.md", "[a](#here)", "[a](#here)"],
    ["docs/cli.md", "[a](https://example.com/x.md)", "[a](https://example.com/x.md)"],
    ["docs/cli.md", "[a](../examples/pipberry.yaml)", `[a](${repo}/blob/main/examples/pipberry.yaml)`],
    ["docs/cli.md", "[a](../profiles)", `[a](${repo}/tree/main/profiles)`],
    ["docs/cli.md", "![a](evidence/a/b01-1.svg)", "![a](/pipberry/evidence/a/b01-1.svg)"],
    ["CHANGELOG.md", "[a](docs/formats.md)", "[a](/pipberry/formats/)"],
    ["docs/cli.md", "[two\nlines](formats.md)", "[two\nlines](/pipberry/formats/)"],
  ])("in %s turns %s into %s", (file, from, to) => expect(body(file, from)).toBe(to));

  it("knows a table that needs the whole width", () => {
    const row = (columns: number) => `# T\n\nText.\n\n|${" a |".repeat(columns)}\n|${"---|".repeat(columns)}\n`;
    expect([page("docs/cli.md", row(7), tree).wide, page("docs/cli.md", row(8), tree).wide]).toEqual([false, true]);
  });

  it("leaves code alone", () => {
    const code = "```md\n[a](nowhere.md)\n```\n\nand `[a](nowhere.md)`";
    expect(body("docs/cli.md", code)).toBe(code);
  });

  it("names the file and the link that leads nowhere", () => {
    expect(() => body("docs/cli.md", "[a](gone.md)")).toThrow("docs/cli.md links to gone.md");
  });
});

describe("the real docs", () => {
  const all = files();
  it("are all there, but for the template", () => {
    expect(all).toContain("docs/correctness.md");
    expect(all).toContain("CHANGELOG.md");
    expect(all).not.toContain("docs/adr/000-template.md");
  });
  it.each(all)("%s converts", (file) => {
    const p = page(file, readFileSync(new URL(`../../../${file}`, import.meta.url), "utf8"));
    expect(p.title).not.toBe("");
    expect(p.description.length).toBeGreaterThan(10);
  });
  it("have addresses of their own", () => expect(new Set(all.map(slug)).size).toBe(all.length));
});
