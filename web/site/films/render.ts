/**
 * Renders a film into public/films: node films/render.ts shrink
 *
 * It needs Chrome, ffmpeg with SVT-AV1 and x264, and oidnDenoise of Intel's Open Image Denoise.
 * With --draft it takes a quarter of the pixels and a third of the light, with --again it only encodes.
 */
import { execFile, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { readFile, rm, writeFile } from "node:fs/promises";
import { stripTypeScriptTypes } from "node:module";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { parseArgs, promisify } from "node:util";
import { chromium } from "playwright-core";
import sharp from "sharp";

const RATE = 30;
/** What is nearly black has to be black, or the edge of the film shows on the page. */
const BLACK = 0.008;
const { positionals, values: asked } = parseArgs({
  allowPositionals: true,
  options: { draft: { type: "boolean" }, again: { type: "boolean" }, out: { type: "string" }, turns: { type: "string" } },
});
const name = positionals[0] ?? "";
if (!/^[a-z]+$/.test(name) || !existsSync(join(import.meta.dirname, `${name}.ts`))) throw new Error(`there is no film called ${name || "nothing"}`);
const out = asked.out ?? join(import.meta.dirname, "../public/films");
const work = join(tmpdir(), "pipberry-films");
const master = join(work, `${name}${asked.draft ? "-draft" : ""}.mkv`);
mkdirSync(work, { recursive: true });
mkdirSync(out, { recursive: true });

if (!asked.again) await shoot();
await encode();

async function shoot() {
  const browser = await chromium.launch({ channel: "chrome", args: ["--use-angle=metal", "--enable-gpu", "--ignore-gpu-blocklist"] });
  const page = await browser.newPage();
  page.on("pageerror", (e) => console.error(e.message));
  await page.route("http://films.test/**", (route) => {
    const file = basename(new URL(route.request().url()).pathname);
    if (!file) return route.fulfill({ contentType: "text/html", body: '<!doctype html><script type="module" src="page.ts"></script>' });
    return route.fulfill({ contentType: "text/javascript", body: stripTypeScriptTypes(readFileSync(join(import.meta.dirname, file), "utf8")) });
  });
  await page.goto(`http://films.test/?film=${name}&scale=${asked.draft ? 0.5 : 1}&turns=${asked.turns ?? (asked.draft ? 12 : 36)}`);
  await page.waitForFunction("window.about", null, { timeout: 60_000 });
  const about = (await page.evaluate("window.about")) as { width: number; height: number; seconds: number };
  const frames = Math.round(about.seconds * RATE) + 1;

  const film = spawn(
    "ffmpeg",
    [
      "-loglevel",
      "error",
      "-y",
      "-f",
      "rawvideo",
      "-pix_fmt",
      "rgb48le",
      "-s",
      `${about.width}x${about.height}`,
      "-framerate",
      `${RATE}`,
      "-i",
      "-",
      "-c:v",
      "ffv1",
      "-pix_fmt",
      "gbrp12le",
      master,
    ],
    {
      stdio: ["pipe", "inherit", "inherit"],
    },
  );
  const start = Date.now();
  const expose = (i: number) => page.evaluate(`window.shoot(${i}, ${RATE})`) as Promise<string>;
  let next = expose(0);
  for (let i = 0; i < frames; i++) {
    const png = Buffer.from(await next, "base64");
    // The next one is exposed while this one is cleaned.
    if (i + 1 < frames) next = expose(i + 1);
    if (!film.stdin.write(await wash(png, about))) await once(film.stdin, "drain");
    if (i % 30 === 29) console.log(`${i + 1} of ${frames} frames, ${((Date.now() - start) / 1000 / (i + 1)).toFixed(1)} s each`);
  }
  await browser.close();
  film.stdin.end();
  await once(film, "close");
}

/** Takes the noise out of a frame. Gives 16 bits for each colour, for dark slopes to stay smooth. */
async function wash(png: Buffer, { width, height }: { width: number; height: number }) {
  const [noisy, clean] = [join(work, `${name}.pfm`), join(work, `${name}-clean.pfm`)];
  const head = Buffer.from(`PF\n${width} ${height}\n-1.0\n`);
  const raw = await sharp(png).removeAlpha().raw().toBuffer();
  const light = new Float32Array(raw.length);
  for (let i = 0; i < raw.length; i++) light[i] = (raw[i] ?? 0) / 255;
  await writeFile(noisy, Buffer.concat([head, Buffer.from(light.buffer)]));
  await promisify(execFile)("oidnDenoise", ["--ldr", noisy, "--srgb", "-o", clean]);
  const got = await readFile(clean);
  const body = got.buffer.slice(got.byteOffset + got.length - raw.length * 4, got.byteOffset + got.length);
  await Promise.all([rm(noisy), rm(clean)]);
  return Buffer.from(Uint16Array.from(new Float32Array(body), (x) => Math.min(1, Math.max(0, (x - BLACK) / (1 - BLACK))) * 65535).buffer);
}

async function encode() {
  const look = "scale=out_color_matrix=bt709:out_range=tv:flags=lanczos+accurate_rnd+full_chroma_int";
  const tags = ["-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709", "-color_range", "tv", "-an", "-movflags", "+faststart"];
  const av1 = ["-vf", `${look},format=yuv420p10le`, "-c:v", "libsvtav1", "-preset", "3", "-crf", "34", "-g", "300", "-svtav1-params", "tune=0:enable-overlays=1", ...tags];
  const avc = ["-vf", `${look},format=yuv420p`, "-c:v", "libx264", "-preset", "veryslow", "-crf", "24", "-refs", "4", "-profile:v", "high", "-tune", "animation", ...tags];
  run("ffmpeg", ["-loglevel", "error", "-y", "-i", master, ...av1, join(out, `${name}.av1.mp4`)]);
  run("ffmpeg", ["-loglevel", "error", "-y", "-i", master, ...avc, join(out, `${name}.mp4`)]);
  const still = join(work, `${name}.png`);
  run("ffmpeg", ["-loglevel", "error", "-y", "-i", master, "-frames:v", "1", "-pix_fmt", "rgb24", still]);
  await sharp(still)
    .webp({ quality: 86, smartSubsample: true })
    .toFile(join(out, `${name}.webp`));
}

function run(command: string, args: string[]) {
  const { status, error, stderr } = spawnSync(command, args);
  if (error || status !== 0) throw new Error(`${command}: ${error?.message ?? stderr}`);
}
