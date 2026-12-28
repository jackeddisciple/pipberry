import { readFileSync } from "node:fs";
import { join } from "node:path";
import { page, plain, root } from "./docs.ts";

export interface Release {
  /** Its page. */
  id: string;
  version: string;
  date: string;
  name: string;
  about: string;
}

const read = (file: string) => readFileSync(join(root, file), "utf8");

/** Every version of the changelog, with what its notes begin with. */
export const releases: Release[] = [...read("CHANGELOG.md").matchAll(/^## \[(\d+\.\d+\.\d+)\] - (\S+)$/gm)].map(([, version = "", date = ""]) => {
  const id = `releases/v${version}`;
  const { title, body } = page(`docs/${id}.md`, read(`docs/${id}.md`));
  return { id, version, date, name: title.replace(`v${version}: `, ""), about: plain(body.trim().split(/\n{2,}/)[0] ?? "") };
});

export function day(date: string): string {
  return new Date(date).toLocaleDateString("en-GB", { dateStyle: "long", timeZone: "UTC" });
}
