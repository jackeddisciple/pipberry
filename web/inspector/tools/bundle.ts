import { mkdir, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";

const at = (path: string) => fileURLToPath(new URL(path, import.meta.url));

/** Where the Go code embeds the viewer from. */
export const dist = at("../../../internal/inspect/web/dist/");

/** Builds the viewer: its files by name. */
export async function bundle(): Promise<Record<string, string>> {
  const { outputFiles } = await build({
    entryPoints: { inspector: at("../src/main.ts"), "inspector.style": at("../src/style.css") },
    outdir: dist,
    bundle: true,
    minify: true,
    write: false,
    charset: "utf8",
    legalComments: "none",
    target: ["chrome120", "firefox120", "safari17.2"],
  });
  return Object.fromEntries(outputFiles.map((f) => [f.path.slice(dist.length).replace(".style", ""), f.text]));
}

if (import.meta.main) {
  await mkdir(dist, { recursive: true });
  for (const [name, text] of Object.entries(await bundle())) await writeFile(dist + name, text);
}
