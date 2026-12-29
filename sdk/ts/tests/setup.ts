import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import type { TestProject } from "vitest/node";

declare module "vitest" {
  interface ProvidedContext {
    /** Where sdk/conformance/cmd/agents answers. */
    agents: string;
  }
}

/**
 * Builds and starts the agents of the conformance vectors. They are Go, so that every SDK is held to the same ones.
 * PIPBERRY_AGENTS is where they answer if they run already.
 */
export default async function setup({ provide }: TestProject) {
  const { PIPBERRY_AGENTS } = process.env;
  if (PIPBERRY_AGENTS) return provide("agents", PIPBERRY_AGENTS);
  const root = fileURLToPath(new URL("../../..", import.meta.url));
  execFileSync("go", ["build", "-o", "bin/agents", "./sdk/conformance/cmd/agents"], { cwd: root, stdio: "inherit" });
  const agents = spawn(`${root}bin/agents`, { stdio: ["pipe", "pipe", "inherit"] });
  const [line] = await once(createInterface(agents.stdout), "line");
  provide("agents", line);
  return async () => {
    agents.stdin.end();
    await once(agents, "exit");
  };
}
