import type { StarlightUserConfig } from "@astrojs/starlight/types";
import { files, slug } from "./docs.ts";
import { releases } from "./releases.ts";

type Sidebar = NonNullable<StarlightUserConfig["sidebar"]>;

const group = (label: string, slugs: string[], collapsed = false) => ({ label, collapsed, items: slugs.map((s) => ({ slug: s })) });
const decisions = files().filter((f) => f.startsWith("docs/adr/"));

export const sidebar: Sidebar = [
  group("Use it", ["install", "playground", "cli", "api", "sdk", "sdk-typescript", "cost"]),
  group("Run it", ["operations", "operations/metrics", "operations/logs", "operations/traces", "operations/runbooks", "operations/security", "storage"]),
  group("Protocol", ["correctness", "protocols/commit", "protocols/read", "protocols/recovery", "protocols/liveness", "protocols/offsets", "protocols/retention", "formats"]),
  group("Test it", ["core", "simulation", "verifier", "provider-lab", "benchmarks"]),
  group("Evidence", [
    "limitations",
    "evidence/traceability",
    "evidence/campaigns",
    "evidence/bug-zoo",
    "evidence/found-bugs",
    "evidence/boundary-matrix",
    "evidence/detection-matrix",
    "evidence/providers",
    "evidence/sim-real",
    "evidence/benchmarks",
    "evidence/b11-verifier",
    "evidence/b12-simulator",
    "evidence/b15-soak",
    "evidence/b16-gc",
  ]),
  group("Decisions", decisions.map(slug), true),
  { label: "Releases", collapsed: true, items: [{ label: "All releases", link: "/releases/" }, ...releases.map((r) => ({ label: `v${r.version}`, slug: r.id }))] },
  { slug: "changelog" },
  group("Blog", ["blog/two-of-a-million"]),
];

export function slugs(entries: Sidebar = sidebar): string[] {
  return entries.flatMap((e) => (typeof e === "string" ? [e] : "items" in e ? slugs(e.items) : "slug" in e ? [e.slug] : []));
}
