import { existsSync, globSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { base, origin } from "../src/address.ts";
import { address, code } from "../src/docs.ts";

const github = /^https:\/\/github\.com\/jackeddisciple\/pipberry\/(?:blob|tree|edit)\/main\/([^#?]*)(?:#(.+))?/;
const root = fileURLToPath(new URL("../../../", import.meta.url));

export interface Result {
  pages: number;
  links: number;
  broken: string[];
}

/** Follows every link and image of a built site that leads into the site or into the repository, headings
 * included, and those of Markdown files that only GitHub shows. */
export function check(dir: string, markdown: Record<string, string> = {}): Result {
  const pages = globSync("**/*.html", { cwd: dir }).sort();
  const html = new Map(pages.map((p) => [p, readFileSync(join(dir, p), "utf8")]));
  const ids = new Map<string, Set<string>>();
  const broken: string[] = [];
  let links = 0;
  for (const [page, text] of html) {
    const here = new URL(base + page.replace(/index\.html$/, ""), origin);
    for (const [, raw = ""] of text.matchAll(/<(?:a|img|script|link|source|iframe)\b[^>]*?\s(?:href|src)="([^"]*)"/g)) {
      const to = decode(raw);
      if (page === "404.html" && to === `${origin}${base}404/`) continue;
      follow(page, to, to.startsWith("https://github.com/") ? inRepository(to) : inSite(to, here));
    }
  }
  for (const [file, text] of Object.entries(markdown)) {
    for (const [, inText, inTag] of text.replace(new RegExp(code.source, "gm"), "").matchAll(/\]\(([^)\s]+)\)|\s(?:href|src|srcset)="([^"]+)"/g)) {
      const raw = inText ?? inTag ?? "";
      const to = /^([a-z]+:|#)/.test(raw) ? raw : address(file, raw);
      if (to.startsWith("#")) follow(file, to, slugs(text).has(to.slice(1)) ? "" : "has no such heading");
      else follow(file, to, to.startsWith("https://github.com/") ? inRepository(to) : inSite(to, new URL(base, origin)));
    }
  }
  return { pages: pages.length + Object.keys(markdown).length, links, broken };

  function follow(from: string, to: string, why: string | undefined) {
    if (why === undefined) return;
    links++;
    if (why !== "") broken.push(`${from}: ${to} ${why}`);
  }

  function inSite(to: string, here: URL): string | undefined {
    const url = new URL(to, here);
    if (url.origin !== origin) return undefined;
    const path = decodeURIComponent(url.pathname);
    if (!path.startsWith(base)) return `is outside ${base}`;
    const file = [path.slice(base.length), `${path.slice(base.length)}index.html`].find((f) => f !== "" && isFile(join(dir, f)));
    if (file === undefined) return "is not there";
    const id = decodeURIComponent(url.hash.slice(1));
    return id === "" || headings(file).has(id) ? "" : "has no such heading";
  }

  function headings(file: string): Set<string> {
    let found = ids.get(file);
    if (!found) {
      found = new Set([...(html.get(file) ?? "").matchAll(/\sid="([^"]*)"/g)].map(([, id = ""]) => decode(id)));
      ids.set(file, found);
    }
    return found;
  }
}

function inRepository(to: string): string | undefined {
  const [, path, id] = github.exec(to) ?? [];
  if (path === undefined) return undefined;
  const file = join(root, decodeURIComponent(path));
  if (!existsSync(file)) return "is not in the repository";
  return id && file.endsWith(".md") && !slugs(readFileSync(file, "utf8")).has(id) ? "has no such heading" : "";
}

/** What GitHub calls the headings of a file. */
function slugs(text: string): Set<string> {
  const headings = text.replace(/^```[\s\S]*?^```/gm, "").matchAll(/^#+ +(.+)$/gm);
  return new Set(
    [...headings].map(([, h = ""]) =>
      h
        .toLowerCase()
        .replace(/[^\p{L}\p{N}\s_-]/gu, "")
        .trim()
        .replace(/\s/g, "-"),
    ),
  );
}

function isFile(path: string): boolean {
  return existsSync(path) && statSync(path).isFile();
}

function decode(text: string): string {
  return text
    .replace(/&#(\d+);/g, (_, n: string) => String.fromCodePoint(Number(n)))
    .replace(/&#x([\da-f]+);/gi, (_, n: string) => String.fromCodePoint(Number.parseInt(n, 16)))
    .replaceAll("&quot;", '"')
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">")
    .replaceAll("&amp;", "&");
}

if (import.meta.main) {
  const outside = ["README.md", "CONTRIBUTING.md", "SECURITY.md"].map((f) => [f, readFileSync(join(root, f), "utf8")]);
  const { pages, links, broken } = check(process.argv[2] ?? "dist", Object.fromEntries(outside));
  for (const b of broken) console.error(b);
  console.log(`${links} links on ${pages} pages, ${broken.length} broken`);
  if (broken.length > 0 || pages === 0) process.exit(1);
}
