import { existsSync, globSync, statSync } from "node:fs";
import { dirname, join, normalize } from "node:path/posix";
import { fileURLToPath } from "node:url";
import { base, repo } from "./address.ts";

export { base, repo };

/** The repository, from wherever a build puts this file. */
export const root = above(dirname(fileURLToPath(import.meta.url)), "go.mod");

function above(dir: string, file: string): string {
  if (existsSync(join(dir, file))) return dir;
  if (dirname(dir) === dir) throw new Error(`no directory up from here has a ${file}`);
  return above(dirname(dir), file);
}

export interface Page {
  id: string;
  title: string;
  description: string;
  body: string;
  /** Has a table that needs the room of the page's outline. */
  wide: boolean;
}

export interface Tree {
  has(path: string): boolean;
  dir(path: string): boolean;
}

const disk: Tree = {
  has: (path) => existsSync(join(root, path)),
  dir: (path) => existsSync(join(root, path)) && statSync(join(root, path)).isDirectory(),
};

/** Every file of the repository that is a page of the site. */
export function files(): string[] {
  const docs = globSync("docs/**/*.md", { cwd: root }).filter((f) => f !== "docs/adr/000-template.md");
  return [...docs.sort(), "CHANGELOG.md"];
}

export function slug(file: string): string {
  return file
    .replace(/^docs\//, "")
    .replace(/(^|\/)README\.md$/, "")
    .replace(/\.md$/, "")
    .toLowerCase();
}

/** Turns a Markdown file of the repository into a page: links between docs
 * lead to pages, links to anything else to GitHub. */
export function page(file: string, text: string, tree: Tree = disk): Page {
  const [, heading, rest] = /^# (.+)\n([\s\S]*)$/.exec(text) ?? [];
  if (heading === undefined || rest === undefined) throw new Error(`${file} does not start with a heading`);
  const title = plain(heading);
  return { id: slug(file), title, description: about(rest) || title, body: signed(relink(file, rest, tree)), wide: /^\|(?:[^|\n]*\|){8,}$/m.test(rest) };
}

export const code = /^```[\s\S]*?^```[^\n]*$|`(?:[^`\n]|\n(?!\n))*`/;
const link = /(?<image>!?)\[(?<label>(?:[^[\]]|\[[^\]]*\])*)\]\((?<to>[^)\s]+)\)/;
const either = new RegExp(`${code.source}|${link.source}`, "gm");

function relink(file: string, text: string, tree: Tree): string {
  return text.replace(either, (all, ...rest) => {
    const found = rest.at(-1) as { image?: string; label?: string; to?: string };
    if (found.to === undefined || /^([a-z]+:|#)/.test(found.to)) return all;
    return `${found.image}[${found.label}](${address(file, found.to, tree)})`;
  });
}

/** Where a link of a file leads to: a page of the site, or else GitHub. */
export function address(file: string, to: string, tree: Tree = disk): string {
  const [path = "", heading] = to.split("#");
  const target = normalize(join(dirname(file), path)).replace(/\/$/, "");
  const at = heading ? `#${heading}` : "";
  if (tree.dir(target)) return `${repo}/tree/main/${target}`;
  if (!tree.has(target)) throw new Error(`${file} links to ${to}, which is not there`);
  if (target.endsWith(".svg") && target.startsWith("docs/")) return base + target.slice("docs/".length);
  if (target === "CHANGELOG.md" || (target.startsWith("docs/") && target.endsWith(".md"))) return `${base}${slug(target)}/${at}`;
  return `${repo}/blob/main/${target}${at}`;
}

/** Release notes end with who made it, a name that GitHub knows how to link. */
function signed(text: string): string {
  return text.replace(/\n@([\w-]+)\s*$/, "\n[@$1](https://github.com/$1)\n");
}

export function plain(text: string): string {
  return text
    .replace(/!?\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/[`*]/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

/** The first sentence of the first paragraph, without a version in front. */
function about(text: string): string {
  const prose = text.split(/\n{2,}/).find((p) => /^\s*[A-Z0-9`"[]/.test(p));
  const words = plain(prose ?? "").replace(/^Version [\d.]+( \([^)]*\))?\. /, "");
  return /^.*?[.:?!](?= |$)/.exec(words)?.[0].replace(/:$/, ".") ?? words;
}
