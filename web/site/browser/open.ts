import { fileURLToPath } from "node:url";
import { preview } from "astro";
import { type Browser, type BrowserContextOptions, chromium, type Page } from "playwright-core";
import sharp from "sharp";
import { afterAll, beforeAll, type TestContext } from "vitest";
import { base } from "../src/address.ts";

export const desk = { viewport: { width: 1440, height: 900 }, permissions: ["clipboard-read", "clipboard-write"] };
export const phone = { viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true };

let server: Awaited<ReturnType<typeof preview>>;
let chrome: Browser;

beforeAll(async () => {
  [server, chrome] = await Promise.all([
    preview({ root: fileURLToPath(new URL("..", import.meta.url)), server: { port: 0 }, logLevel: "error" }),
    // A graphics card draws some parts of a page and the processor others, not the same ones each time.
    chromium.launch({ channel: "chrome", args: ["--disable-gpu-rasterization"] }),
  ]);
});
afterAll(() => Promise.all([chrome?.close(), server?.stop()]));

/** Opens a page of the built site. The test fails if the page complains about anything. */
export async function open({ expect, onTestFinished }: TestContext, path = "", how: BrowserContextOptions = desk): Promise<Page> {
  const context = await chrome.newContext(how);
  context.setDefaultTimeout(15_000);
  const page = await context.newPage();
  // A Mac writes the shortcut of the search shorter than everybody else does.
  await page.addInitScript(() => Object.defineProperty(navigator, "platform", { value: "Linux x86_64" }));
  const wrong: string[] = [];
  page.on("console", (m) => ["error", "warning"].includes(m.type()) && wrong.push(m.text()));
  page.on("pageerror", (e) => wrong.push(e.message));
  onTestFinished(async () => {
    await context.close();
    expect(wrong).toEqual([]);
  });
  await page.goto(`http://localhost:${server.port}${base}${path}`);
  return page;
}

/** Chrome does not draw the edge of a letter the same each time. More of 255 than this, and something moved. */
const SHADE = 16;

/** Whether two pictures look the same. */
export async function same(a: Buffer, b: Buffer): Promise<boolean> {
  const [x, y] = await Promise.all([a, b].map((picture) => sharp(picture).raw().toBuffer()));
  return x !== undefined && x.length === y?.length && x.every((v, i) => Math.abs(v - (y[i] ?? 0)) <= SHADE);
}

/** Brings something to the middle of the window. */
export const show = (page: Page, what: string) =>
  page
    .locator(what)
    .first()
    .evaluate((el) => el.scrollIntoView({ block: "center", behavior: "instant" }));
