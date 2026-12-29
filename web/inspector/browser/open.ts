import { pathToFileURL } from "node:url";
import { type Browser, type BrowserContextOptions, chromium, firefox, type Page, webkit } from "playwright-core";
import { afterAll, inject, type TestContext } from "vitest";

/** Playwright's own, so that the same pictures come out everywhere: playwright-core install chromium-headless-shell firefox webkit. */
const kinds = { chromium, firefox, webkit };
export type Kind = keyof typeof kinds;
export const browsers = (process.env.BROWSERS || "chromium").split(",") as Kind[];

/** Has Chromium draw with the processor, and place letters where they are and not where a system likes them. */
const alike = ["--disable-gpu", "--disable-lcd-text", "--font-render-hinting=none"];

export const desk = { viewport: { width: 1280, height: 800 } };
export const phone = { viewport: { width: 390, height: 844 }, hasTouch: true };

const started = new Map<Kind, Promise<Browser>>();
afterAll(async () => {
  for (const browser of started.values()) await (await browser).close();
});

interface How extends BrowserContextOptions {
  /** Whether the test fails if the page asks for anything or complains. */
  silent?: boolean;
  /** What to do before there is a page. */
  first?: (page: Page) => Promise<unknown>;
}

/** Opens a page from the disk, without a network. */
export async function open({ expect, onTestFinished }: TestContext, kind: Kind, name: string, { silent = true, first, ...how }: How = desk): Promise<Page> {
  if (!started.has(kind)) started.set(kind, kinds[kind].launch(kind === "chromium" ? { args: alike } : {}));
  const context = await (await (started.get(kind) as Promise<Browser>)).newContext({ offline: true, colorScheme: "dark", ...how });
  context.setDefaultTimeout(15_000);
  const page = await context.newPage();
  const [file, hash = ""] = name.split("#");
  const address = `${pathToFileURL(`${inject("pages")}/${file}.html`)}`;
  const asked: string[] = [];
  const wrong: string[] = [];
  page.on("request", (r) => r.url().split("#")[0] !== address && asked.push(r.url()));
  page.on("console", (m) => m.type() === "error" && wrong.push(m.text()));
  page.on("pageerror", (e) => void wrong.push(e.message));
  onTestFinished(async () => {
    await context.close();
    if (silent) expect({ asked, wrong }).toEqual({ asked: [], wrong: [] });
  });
  await first?.(page);
  await page.goto(address + (hash && `#${hash}`));
  for (const drawn of [".row", ".marks .mark"]) await page.locator(drawn).first().waitFor({ state: "attached" });
  return page;
}

/** The chosen entry: its class, words and address. */
export const chosen = (page: Page) =>
  page.evaluate(() => ({ is: document.querySelector(".about h2")?.textContent, says: document.querySelector(".said")?.textContent, at: location.hash }));

/** The entries in the list, as the terminal has them: time, lane and words. */
export const entries = (page: Page, side = 0) =>
  page.locator(`.list [data-side="${side}"]`).evaluateAll((all) => all.map((e) => [".at", ".who", ".what"].map((part) => e.querySelector(part)?.textContent ?? "").join("  ")));
