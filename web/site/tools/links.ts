import { existsSync, globSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const origin = "https://jackeddisciple.github.io";
const base = "/pipberry/";
const github = /^https:\/\/github\.com\/jackeddisciple\/pipberry\/(?:blob|tree|edit)\/main\/([^#?]*)/;
const root = fileURLToPath(new URL("../../../", import.meta.url));

export interface Result {
  pages: number;
  links: number;
  broken: string[];
}

/** Follows every link and image of a built site that leads into the site or
 * into the repository, headings included. */
export function check(dir: string): Result {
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
      const why = to.startsWith("https://github.com/") ? inRepository(to) : inSite(to, here);
      if (why === undefined) continue;
      links++;
      if (why !== "") broken.push(`${page}: ${to} ${why}`);
    }
  }
  return { pages: pages.length, links, broken };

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
  const path = github.exec(to)?.[1];
  if (path === undefined) return undefined;
  return existsSync(join(root, decodeURIComponent(path))) ? "" : "is not in the repository";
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
  const { pages, links, broken } = check(process.argv[2] ?? "dist");
  for (const b of broken) console.error(b);
  console.log(`${links} links on ${pages} pages, ${broken.length} broken`);
  if (broken.length > 0 || pages === 0) process.exit(1);
}
