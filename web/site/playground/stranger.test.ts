import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { promisify } from "node:util";
import type { AxeResults } from "axe-core";
import { type Browser, type BrowserContextOptions, chromium, type Page } from "playwright-core";
import { afterAll, beforeAll, expect, onTestFinished, test } from "vitest";

/** One that is up, see scripts/playground-check.sh. All of this takes one of its tokens. */
const at = process.env.PLAYGROUND || "http://127.0.0.1:19190";
const axe = readFileSync(createRequire(import.meta.url).resolve("axe-core/axe.min.js"), "utf8");
const run = promisify(execFile);

let chrome: Browser;
/** What a browser that has been there keeps. */
let been: Exclude<BrowserContextOptions["storageState"], string | undefined>;

/** Opens the page. If it should be silent the test fails when it complains, or asks anybody else for anything. */
const open = async (how: BrowserContextOptions = {}, silent = true) => {
  const context = await chrome.newContext({ permissions: ["clipboard-read", "clipboard-write"], ...how });
  const page = await context.newPage();
  const wrong: string[] = [];
  page.on("console", (m) => m.type() === "error" && wrong.push(m.text()));
  page.on("pageerror", (e) => wrong.push(e.message));
  page.on("request", (r) => new URL(r.url()).origin !== new URL(at).origin && r.url() !== "data:," && wrong.push(r.url()));
  onTestFinished(async () => {
    await context.close();
    if (silent) expect(wrong).toEqual([]);
  });
  await page.goto(at);
  await page.getByText("tokens left today").waitFor();
  return page;
};
const block = (page: Page, name: string) => page.locator(`[data-for=${name}]`).innerText();
const paste = async (page: Page, name: string) => (await run("bash", ["-c", await block(page, name)])).stdout;

beforeAll(async () => {
  chrome = await chromium.launch({ channel: "chrome" });
  const context = await chrome.newContext();
  const page = await context.newPage();
  await page.goto(at);
  await page.getByRole("button", { name: "Get a token" }).click();
  await page.getByText("Good until").waitFor();
  been = await context.storageState();
  await context.close();
});
afterAll(() => chrome?.close());

test("what the page shows works when it is pasted", async () => {
  const page = await open({ storageState: been });
  const said = await paste(page, "shell");
  expect(said).toMatch(/^produced 5 records to guest-\w{8}\.orders$/m);
  expect(said.match(/^\d\torder-\d\t.*$/gm)).toEqual([1, 2, 3, 4, 5].map((n) => `${n - 1}\torder-${n}\t{"qty":${n}}`));

  const [first, again] = [await paste(page, "curl"), await paste(page, "curl")];
  expect(first).toContain("RESULT_COMMITTED");
  expect(again).toContain("RESULT_DUPLICATE");
  expect(again.match(/"value": ?"aGk="/g)).toHaveLength(1);
});

test("a token is still there when somebody comes back, and gone the next day", async () => {
  const page = await open({ storageState: been });
  const topic = await page.locator("#topic").innerText();
  await page.reload();
  expect(await page.locator("#topic").innerText()).toBe(topic);
  expect(await page.locator("#calls").innerText()).toMatch(/^[\d,]+ a second, [\d,]+ a day, \d+ at a time$/);
  await page.evaluate(() => localStorage.setItem("mine", JSON.stringify({ ...JSON.parse(localStorage.getItem("mine") ?? ""), until: new Date(Date.now() - 1000) })));
  await page.reload();
  await page.getByRole("button", { name: "Get a token" }).waitFor();
  expect(await page.locator("#yours").isVisible()).toBe(false);
});

test("copies what it shows", async () => {
  const page = await open({ storageState: been });
  await page.getByRole("button", { name: "Copy" }).first().click();
  await page.getByText("Copied").waitFor();
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(await page.locator("[data-for=shell]").textContent());
});

const none = "all 200 tokens of today are gone, there are more after midnight UTC";
test.each([
  ["there are none left", { status: 429, json: { error: none } }, none],
  ["nobody answers", undefined, "Nobody answered. Try again in a moment."],
])("says so when %s", async (_, answer, said) => {
  const page = await open({}, false);
  await page.route("**/token", (route) => (answer ? route.fulfill(answer) : route.abort()));
  await page.getByRole("button", { name: "Get a token" }).click();
  await page.getByText(said).waitFor();
  expect(await page.getByRole("button", { name: "Get a token" }).isEnabled()).toBe(true);
  expect(await page.locator("#yours").isVisible()).toBe(false);
});

test("shows the token to somebody whose browser keeps nothing", async () => {
  const page = await open();
  await page.addInitScript(() => {
    const get = () => {
      throw new DOMException("The operation is insecure.", "SecurityError");
    };
    Object.defineProperty(window, "localStorage", { get });
  });
  await page.route("**/token", (route) => route.fulfill({ status: 201, json: { token: "t", topic: "guest-1.orders", until: new Date(Date.now() + 1000), limits: ["open=8"] } }));
  await page.reload();
  await page.getByRole("button", { name: "Get a token" }).click();
  await page.getByText("guest-1.orders").first().waitFor({ timeout: 5000 });
  expect(await page.getByRole("status").innerText()).toContain("tokens left today");
});

test.for([360, 768, 1440])("fits %i pixels and can be read by everybody", async (width) => {
  for (const storageState of [{ cookies: [], origins: [] }, been]) {
    const page = await open({ storageState, bypassCSP: true, viewport: { width, height: 850 } });
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBe(0);
    await page.evaluate(axe);
    const found = (await page.evaluate("axe.run(document, { resultTypes: ['violations'] })")) as AxeResults;
    expect(found.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(", ")}`)).toEqual([]);
  }
});
