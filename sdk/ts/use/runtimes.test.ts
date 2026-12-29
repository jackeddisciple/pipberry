import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { readdirSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { basename, join } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { build } from "esbuild";
import { chromium, firefox, webkit } from "playwright-core";
import { expect, inject, test } from "vitest";

const folder = inject("folder");
const agents = inject("agents");

/** One file with the story and the package as it was installed. */
async function bundle(name: string, last: string, format: "esm" | "iife" = "esm") {
  const contents = `import * as sdk from "@pipberry/client"; import { story } from ${JSON.stringify(join(import.meta.dirname, "story.ts"))}; ${last}`;
  const outfile = join(folder, name);
  await build({ stdin: { contents, resolveDir: folder }, bundle: true, format, outfile, target: "es2023", platform: "neutral", mainFields: ["module", "main"], logLevel: "error" });
  return outfile;
}

const clean = { vectors: readdirSync(new URL("../../conformance/vectors", import.meta.url)).length, wrong: [] };

/** Programs are taken from npm, none is part of the repository. */
const programs = {
  "the oldest Node it takes": ["-p", "node@22.0.0", "node"],
  "Node 24": ["-p", "node@24", "node"],
  "the newest Node": ["-p", "node@26", "node"],
  Bun: ["-p", "bun@1.5.0", "bun"],
  Deno: ["-p", "deno@2.9.10", "deno", "run", "--allow-net"],
};

test.concurrent.for(Object.entries(programs))("%s", async ([name, how], { expect }) => {
  const file = await bundle(`${name.replaceAll(" ", "")}.mjs`, `story(sdk, ${JSON.stringify(agents)}).then((r) => console.log(JSON.stringify(r)));`);
  const { stdout } = await promisify(execFile)("npx", ["-y", ...how, file], { cwd: folder });
  expect(JSON.parse(stdout)).toEqual(clean);
});

test("a Worker", async ({ onTestFinished }) => {
  const worker = basename(await bundle("worker.mjs", `export default { fetch: async () => Response.json(await story(sdk, ${JSON.stringify(agents)})) };`));
  await writeFile(
    join(folder, "worker.capnp"),
    `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = (modules = [(name = "worker", esModule = embed "${worker}")], compatibilityDate = "2026-12-01", globalOutbound = "net")),
    (name = "net", network = (allow = ["public", "private", "local"])),
  ],
  sockets = [(name = "http", address = "127.0.0.1:0", http = (), service = "main")],
);`,
  );
  // Its own group: npx and the shell below it may go without a word to what they run.
  const workerd = spawn("npx", ["-y", "-p", "workerd@1.20261225.1", "workerd", "serve", "worker.capnp", "--control-fd=1"], {
    cwd: folder,
    detached: true,
    stdio: ["ignore", "pipe", "inherit"],
  });
  onTestFinished(() => void process.kill(-Number(workerd.pid)));
  const [listening] = await once(createInterface(workerd.stdout), "line");
  const answer = await fetch(`http://127.0.0.1:${JSON.parse(listening).port}/`);
  expect(await answer.json()).toEqual(clean);
});

/** Chrome is the one on the machine, the others are Playwright's: npx playwright-core install firefox webkit. */
const browsers = (process.env.BROWSERS || "chrome").split(",");

test.concurrent.for(browsers)("a page in %s", async (name, { expect, onTestFinished }) => {
  const script = await bundle(`${name}.js`, "globalThis.story = (agents) => story(sdk, agents);", "iife");
  const server = createServer((req, res) => {
    if (req.url !== "/") return res.writeHead(404).end();
    return res.setHeader("Content-Type", "text/html").end("<!doctype html><title>a shop</title>");
  }).listen(0, "localhost");
  const browser = await (name === "firefox" ? firefox.launch() : name === "webkit" ? webkit.launch() : chromium.launch({ channel: "chrome" }));
  onTestFinished(async () => {
    await browser.close();
    server.close();
  });
  const page = await browser.newPage();
  await page.goto(`http://localhost:${(server.address() as AddressInfo).port}/`);
  await page.addScriptTag({ path: script });
  expect(await page.evaluate((at) => (globalThis as unknown as { story(at: string): Promise<unknown> }).story(at), agents)).toEqual(clean);
});
