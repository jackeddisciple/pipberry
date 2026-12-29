import type { IconSvgElement } from "@hugeicons/react";
import { base, repo } from "./address.ts";
import * as icons from "./icons.ts";

export interface Item {
  label: string;
  says: string;
  href: string;
  icon: IconSvgElement;
}

export interface Menu {
  label: string;
  items: Item[];
}

const item = (label: string, says: string, page: string, icon: IconSvgElement): Item => ({ label, says, href: `${base}${page}/`, icon });

export const menus: Menu[] = [
  {
    label: "Docs",
    items: [
      item("Install", "Homebrew, an archive, the image or Go", "install", icons.Download),
      item("Playground", "One to share, a token each", "playground", icons.Try),
      item("Go SDK", "Producers, consumers and groups", "sdk", icons.Source),
      item("TypeScript SDK", "Node, browsers and Workers", "sdk-typescript", icons.Typescript),
      item("CLI", "Run, read, inspect and verify", "cli", icons.Command),
      item("HTTP API", "Connect, gRPC and plain JSON", "api", icons.Api),
      item("Operations", "Deploy it, watch it, fix it", "operations", icons.Server),
      item("Cost", "What a workload takes in a month", "cost", icons.Coins),
    ],
  },
  {
    label: "Protocol",
    items: [
      item("The contract", "What is promised, and what is not", "correctness", icons.Agreement),
      item("Commit", "One slot, one winner", "protocols/commit", icons.Link),
      item("Recovery", "From a checkpoint to the head", "protocols/recovery", icons.Restore),
      item("Formats", "Every byte in the bucket", "formats", icons.Document),
      item("Simulation", "A cluster that replays from a seed", "simulation", icons.Dices),
      item("Verifier", "Audits a bucket from its bytes", "verifier", icons.Audit),
    ],
  },
  {
    label: "Evidence",
    items: [
      item("Bug zoo", "Bugs planted to test the tests", "evidence/bug-zoo", icons.Bug),
      item("Bugs it found", "The ones nobody planted", "evidence/found-bugs", icons.Microscope),
      item("Campaigns", "What ran before each release", "evidence/campaigns", icons.Scatter),
      item("Benchmarks", "With raw data and environment", "evidence/benchmarks", icons.Speed),
      item("Object stores", "What each was seen to do", "evidence/providers", icons.Bucket),
      item("Known limits", "What nobody has shown yet", "limitations", icons.Limits),
    ],
  },
];

export const plain = [
  { label: "Releases", href: `${base}releases/` },
  { label: "Changelog", href: `${base}changelog/` },
  { label: "Blog", href: `${base}blog/two-of-a-million/` },
];

export const start = `${base}install/`;

export const project = [
  { label: "GitHub", href: repo },
  ...plain,
  { label: "Decisions", href: `${base}adr/001-go-engine/` },
  { label: "Contributing", href: `${repo}/blob/main/CONTRIBUTING.md` },
  { label: "Security", href: `${repo}/blob/main/SECURITY.md` },
  { label: "License", href: `${repo}/blob/main/LICENSE` },
];
