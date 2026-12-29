import { readFileSync } from "node:fs";
import { join } from "node:path";
import { base, root } from "./docs.ts";
import { openAt } from "./open.ts";

const read = (file: string) => readFileSync(join(root, file), "utf8");
/** The number a cell says, also if it is a link. */
const number = (text: string) => Number(text.replace(/\]\(.*/, "").replace(/[^\d.]/g, ""));

/** What a page says, or an error once it says something else. */
export function quote(file: string, pattern: RegExp): string {
  const said = pattern.exec(read(file))?.[1];
  if (said === undefined) throw new Error(`${file} no longer says ${pattern}`);
  return said;
}

/** The rows of the first table with these columns. */
export function rows(text: string, header: string): Record<string, string>[] {
  const lines = text.split("\n");
  const at = lines.findIndex((l) => l.startsWith(header));
  if (at < 0) throw new Error(`no table starts with ${header}`);
  const cells = (line: string) =>
    line
      .slice(1, line.lastIndexOf("|"))
      .split(/(?<!\\)\|/)
      .map((c) => c.trim().replaceAll("\\|", "|"));
  const names = cells(lines[at] ?? "");
  const end = lines.findIndex((l, i) => i > at && !l.startsWith("|"));
  return lines.slice(at + 2, end < 0 ? undefined : end).map((line) => Object.fromEntries(cells(line).map((c, i) => [names[i], c])));
}

export interface Fact {
  value: string;
  href: string;
}

const fact = (page: string, pattern: RegExp, heading = ""): Fact => ({
  value: quote(`docs/${page}.md`, pattern),
  href: `${base}${page}/${heading && `#${heading}`}`,
});

export const facts = {
  seeds: fact("evidence/campaigns", /\*\*No seed of ([\d,]+) broke an invariant\*\*/),
  soak: fact("evidence/b15-soak", /Appends that fail for good \| [\d.]+% \| 0% \(0 of (\d+)\)/),
  recovery: fact("evidence/benchmarks", /\| recovery after 1,000,000 commits +\| [\d.]+% +\| (\d+ ms)/, "b-00-the-targets-over-five-minutes-a-run"),
  append: fact("evidence/benchmarks", /\| 1,000 appends a second +\| [\d.]+% +\| (\d+ ms)/, "b-00-the-targets-over-five-minutes-a-run"),
  takeover: fact("evidence/benchmarks", /\| 10s +\| 100\.00% +\| [\d.]+ +\| ([\d,]+) ms/, "b-07-takeover-by-lease-timeout"),
  shared: fact("cost", /With 16 busy groups that is (\d+) PUTs a flush\s+instead of 32/, "flushes-and-groups-decide-it"),
};

export interface Bug {
  name: string;
  does: string;
  breaks: string;
  /** What the invariant it breaks asks for. */
  rule: string;
  /** Seeds until the simulator found it, at the median. */
  median: number;
  /** Events of the first run that failed, and of what the minimizer left of it. */
  events: number;
  left: number;
  /** The run that shows it, and the same run beside one without the bug. */
  href: string;
  beside: string;
}

const invariants = Object.fromEntries(rows(read("docs/evidence/traceability.md"), "| Invariant | What must hold |").map((r) => [r.Invariant, r["What must hold"]]));
const zoo = read("docs/evidence/bug-zoo.md");

export const bugs: Bug[] = [...rows(zoo, "| ID | Bug |"), ...rows(zoo, "| Bug | What it does |")].map((r) => {
  const name = /`([^`]+)`/.exec(r.Bug ?? "")?.[1] ?? "";
  return {
    name,
    does: r["What it does"] ?? "",
    breaks: r.Breaks ?? "",
    rule: invariants[r.Breaks ?? ""] ?? "",
    median: number(r.Median ?? ""),
    events: number(r.Events ?? ""),
    left: number(r.Minimized ?? ""),
    href: `${base}counterexamples/${name}.html`,
    beside: `${base}counterexamples/${name}-side-by-side.html`,
  };
});

export const damage = rows(read("docs/evidence/detection-matrix.md"), "| Damage | What happens |").length;

export const playground = openAt(read("docs/playground.md"));

export const release = quote("CHANGELOG.md", /^## \[(\d+\.\d+\.\d+)\]/m);

export interface Spend {
  flushes: string[];
  /** Commit groups that 64 partitions are in. */
  groups: number[];
  dollars: Record<string, number[]>;
}

/** What S3 asks for 64 busy partitions, by flush interval and number of groups. */
export const spend: Spend = (() => {
  const [head = "", ...lines] = quote("docs/cost.md", /\n(flush +64 groups[\s\S]*?)\n```/).split("\n");
  const dollars = Object.fromEntries(
    lines.map((l) => {
      const [flush = "", ...prices] = l.split(/\s+/);
      return [flush, prices.map(number)];
    }),
  );
  return { flushes: Object.keys(dollars), groups: [...head.matchAll(/(\d+) groups?/g)].map((m) => Number(m[1])), dollars };
})();
