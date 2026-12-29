import { execFileSync } from "node:child_process";
import { mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type { TestProject } from "vitest/node";
import agents from "../tests/setup.ts";

declare module "vitest" {
  interface ProvidedContext {
    /** A folder outside the repository that has the package installed, as somebody else's project does. */
    folder: string;
    /** What was installed: PIPBERRY_TARBALL, or else the package as it is now. */
    tarball: string;
  }
}

export default async function setup(project: TestProject) {
  const folder = await mkdtemp(join(tmpdir(), "pipberry-client-"));
  let { PIPBERRY_TARBALL: tarball } = process.env;
  if (!tarball) {
    execFileSync("corepack", ["pnpm", "pack", "--pack-destination", folder], { cwd: join(import.meta.dirname, ".."), stdio: ["ignore", "ignore", "inherit"] });
    tarball = join(folder, (await readdir(folder)).find((f) => f.endsWith(".tgz")) ?? "no tarball");
  }
  await writeFile(join(folder, "package.json"), JSON.stringify({ private: true, type: "module" }));
  execFileSync("npm", ["install", "--no-audit", "--no-fund", "--loglevel=error", resolve(tarball), "@types/node@22"], { cwd: folder, stdio: ["ignore", "ignore", "inherit"] });
  project.provide("folder", folder);
  project.provide("tarball", resolve(tarball));
  const stop = await agents(project);
  return async () => {
    await stop?.();
    await rm(folder, { recursive: true });
  };
}
