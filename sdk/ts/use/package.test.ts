import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import { build } from "esbuild";
import { describe, expect, inject, test } from "vitest";
import { post } from "../tests/vectors.ts";

const agents = inject("agents");
const folder = inject("folder");
const tarball = inject("tarball");
const said = (program: string, ...args: string[]) => {
  try {
    return execFileSync(program, args, { cwd: folder, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
  } catch (e) {
    const { stdout, stderr } = e as { stdout: string; stderr: string };
    throw new Error(`${program} ${args.join(" ")}\n${stdout}${stderr}`);
  }
};

test("the package holds the built files, a README and the license", () => {
  const files = said("tar", "tzf", tarball)
    .trim()
    .split("\n")
    .map((f) => f.replace("package/", ""));
  expect(files.filter((f) => !f.startsWith("dist/")).sort()).toEqual(["LICENSE", "README.md", "package.json"]);
  const built = files.filter((f) => f.startsWith("dist/"));
  expect(built.filter((f) => !/\.(js|js\.map|d\.ts)$/.test(f))).toEqual([]);
  for (const f of ["dist/index.js", "dist/index.d.ts"]) expect(built).toContain(f);
  const { scripts, devDependencies, ...pack } = JSON.parse(said("tar", "xzOf", tarball, "package/package.json"));
  expect(pack).toMatchObject({
    name: "@pipberry/client",
    type: "module",
    sideEffects: false,
    license: "MIT",
    repository: { url: "git+https://github.com/jackeddisciple/pipberry.git" },
  });
  expect(Object.keys(pack.dependencies)).toEqual(["@bufbuild/protobuf", "@connectrpc/connect", "@connectrpc/connect-web"]);
});

test("publint and attw have nothing to say", () => {
  expect(said("npx", "-y", "publint@0.3.25", "--strict", tarball)).toContain("All good");
  expect(said("npx", "-y", "@arethetypeswrong/cli@0.18.6", tarball, "--profile", "esm-only", "--no-emoji", "--no-color")).toMatch(/node16 \(from ESM\) │ OK/);
});

const blocks = (page: string) => [...page.matchAll(/^```ts\n([\s\S]*?)^```$/gm)].map(([, code = ""]) => code);

test("the README does what it says", async () => {
  const [code = ""] = blocks(said("tar", "xzOf", tarball, "package/README.md"));
  const cluster = await post<{ id: string; agents: { url: string }[] }>(`${agents}/real`, { agents: 1 });
  await writeFile(join(folder, "readme.mjs"), code.replace("http://localhost:9090", cluster.agents[0]?.url ?? ""));
  expect(said(process.execPath, "readme.mjs")).toBe("0n { qty: 1 }\n");
  await post(`${agents}/real/${cluster.id}/stop`, {});
});

describe("types", () => {
  test("lead to no types of anybody else", () => {
    const all = new Set(["index.d.ts"]);
    for (const file of all) {
      const text = readFileSync(join(folder, "node_modules/@pipberry/client/dist", file), "utf8");
      for (const [, from = ""] of text.matchAll(/(?:from|import\()\s*"([^"]+)"/g)) {
        expect(from, `in ${file}`).toMatch(/^\.\//);
        all.add(from.slice(2).replace(/\.[jt]s$/, ".d.ts"));
      }
    }
    expect([...all].sort()).toEqual(["client.d.ts", "consumer.d.ts", "errors.d.ts", "index.d.ts", "offsets.d.ts", "producer.d.ts"]);
  });
  const code = `import { type Client, type ConsumerRecord, createClient, OffsetConflictError, PipberryError, type Sent } from "@pipberry/client";
export async function shop(client: Client, signal: AbortSignal): Promise<bigint> {
  const producer = client.producer("orders", { maxBatchDelayMs: 20 });
  const sent: Sent = await producer.send({ key: "order-42", value: new Uint8Array([1]), headers: { trace: "abc" } });
  const consumer = client.consumer("orders", { partition: sent.partition, from: sent.offset, fresh: true, group: { name: "billing", member: "m1" }, signal });
  for await (const r of consumer) {
    const record: ConsumerRecord = r;
    const { qty } = record.json<{ qty: number }>();
    if (qty > 1) break;
  }
  try {
    await consumer.commit();
  } catch (e) {
    if (e instanceof OffsetConflictError) return e.current.offset;
    if (e instanceof PipberryError && e.code === "unknown_result") return 0n;
    throw e;
  }
  return consumer.offset;
}
export const client = createClient({ baseUrl: "http://localhost:9090", token: "secret", fetch });
`;
  const guide = ["docs/sdk-typescript.md", "README.md"].flatMap((f) => blocks(readFileSync(join(import.meta.dirname, "../../..", f), "utf8")));
  const guided = `import type { Client, Producer } from "@pipberry/client";
${[...new Set(guide.flatMap((b) => b.match(/^import .*$/gm) ?? []))].join("\n")}
declare const client: Client, producer: Producer, token: string, body: Uint8Array<ArrayBuffer>, orders: { id: string }[];
declare function handle(offset: bigint, value: unknown): Promise<void>;
declare function report(e: unknown): void;
${guide.map((b, i) => `export async function example${i}() {\n${b.replace(/^import .*$/gm, "")}}`).join("\n")}
`;
  test("of the guide and the README are those of the package", () => expect(guide.length).toBeGreaterThan(3));
  const projects = {
    "of a server": { module: "nodenext", lib: ["es2023"], types: ["node"] },
    "of a page": { module: "preserve", moduleResolution: "bundler", lib: ["es2023", "dom", "dom.iterable"], types: [] },
  };
  test.each(["5.7", "6.0", "latest"].flatMap((v) => Object.entries(projects).map(([name, options]) => ({ v, name, options }))))(
    "hold in a project $name with TypeScript $v",
    async ({ v, name, options }) => {
      const config = join(folder, `tsconfig.${name.split(" ").at(-1)}.${v}.json`);
      await writeFile(join(folder, "shop.ts"), code);
      await writeFile(join(folder, "guide.ts"), guided);
      await writeFile(
        config,
        JSON.stringify({ compilerOptions: { ...options, target: "es2023", strict: true, exactOptionalPropertyTypes: true, noEmit: true }, files: ["shop.ts", "guide.ts"] }),
      );
      expect(said("npx", "-y", "-p", `typescript@${v}`, "tsc", "-p", config)).toBe("");
    },
  );
});

test("it can be required too, from the oldest Node that knows how", () => {
  const code = `const { createClient, MAX_RECORD_BYTES } = require("@pipberry/client"); console.log(typeof createClient, MAX_RECORD_BYTES);`;
  expect(said("npx", "-y", "-p", "node@22.12.0", "node", "--input-type=commonjs", "--no-warnings", "-e", code).trim()).toBe("function 8388608");
});

test("a page pays little for it", async () => {
  const contents = `import { createClient } from "@pipberry/client"; globalThis.client = createClient({ baseUrl: "http://localhost:9090" });`;
  const { outputFiles } = await build({ stdin: { contents, resolveDir: folder }, bundle: true, minify: true, format: "esm", write: false, target: "es2023" });
  const size = gzipSync(outputFiles[0]?.contents ?? "").length;
  expect(size).toBeGreaterThan(5_000);
  expect(size).toBeLessThan(50_000);
  console.log(`minified and gzipped: ${size} bytes`);
});

test("every map leads to its source", () => {
  for (const file of ["index", "client", "producer", "consumer"]) {
    const map = JSON.parse(readFileSync(join(folder, `node_modules/@pipberry/client/dist/${file}.js.map`), "utf8"));
    expect(map.sourcesContent[0]).toContain("export");
  }
});
