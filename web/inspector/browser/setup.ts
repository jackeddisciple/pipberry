import { execFile } from "node:child_process";
import { mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import type { TestProject } from "vitest/node";

declare module "vitest" {
  interface ProvidedContext {
    /** Where the pages are: one a kept bundle, with what a terminal shows of it as .txt, and some side by side. */
    pages: string;
  }
}

const root = new URL("../../../", import.meta.url).pathname;
const run = promisify(execFile);

/** Has the program as it is built draw the pages. */
export default async function setup(project: TestProject) {
  const pages = await mkdtemp(join(tmpdir(), "pipberry-inspector-"));
  const draw = async (to: string, ...args: string[]) => {
    const { stdout } = await run(`${root}bin/pipberry`, ["sim", ...args], { cwd: root, maxBuffer: 1 << 28 });
    await writeFile(join(pages, to), stdout);
  };
  const work = ["ack-on-timeout", "gc-skips-slot-check"].map((bug) => () => draw(`${bug}.both.html`, "diff", "--without-plant", "--html", `testdata/zoo/${bug}`));
  for (const kept of ["testdata/zoo", "testdata/corpus"]) {
    for (const name of await readdir(root + kept)) {
      work.push(async () => {
        await draw(`${name}.html`, "inspect", "--html", `${kept}/${name}`);
        await draw(`${name}.txt`, "inspect", "--all", `${kept}/${name}`);
      });
    }
  }
  await Promise.all(
    Array.from({ length: 6 }, async () => {
      for (let next = work.pop(); next; next = work.pop()) await next();
    }),
  );
  project.provide("pages", pages);
  return () => rm(pages, { recursive: true });
}
