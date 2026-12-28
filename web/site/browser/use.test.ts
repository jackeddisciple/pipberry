import type { Page } from "playwright-core";
import { describe, test } from "vitest";
import { cast, chapters, script } from "../src/demo.ts";
import { spend } from "../src/facts.ts";
import { desk, open, phone, same, show } from "./open.ts";

const text = (page: Page, what: string) => page.locator(what).first().textContent();
const film = (page: Page, what: string) =>
  page
    .locator(`${what} video`)
    .first()
    .evaluate((v: HTMLVideoElement) => ({ at: v.currentTime, plays: !v.paused, ended: v.ended }));
/** Whether what is in the window stays the same for a second. */
const still = async (page: Page, what: string) => {
  const take = () => (what === "body" ? page.screenshot() : page.locator(what).screenshot());
  const before = await take();
  await page.waitForTimeout(1000);
  return same(before, await take());
};
/** The newest line of the bucket at the top of the page. */
const newest = async (page: Page) => (await page.locator(".keep li.fresh > div > *").allTextContents()).join(" ").trim();
/** How many ms the clock of the race shows. */
const clock = async (page: Page) => Number.parseFloat((await text(page, "[data-clock]")) ?? "");
const act = (page: Page) => page.evaluate(() => document.querySelector(".acts [aria-current] strong")?.textContent);

describe.concurrent("nothing moves by itself", () => {
  test.for([".relay", ".stage", ".numbers", "#features .clip", "#features .two", "#evidence .bugs", "#evidence .clip", "#demo", "#use", "#cost", "#limits", ".start"])(
    "%s",
    async (part, context) => {
      const page = await open(context);
      await show(page, part);
      await page.waitForLoadState("networkidle");
      await page.waitForTimeout(700);
      context.expect(await still(page, "body")).toBe(true);
    },
  );
});

describe.concurrent("whoever points at something sees it move", () => {
  test("events reach the bucket, and then the other services", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    context.expect(await newest(page)).toBe("Shipment left Singapore 4,218,908");
    await page.hover(".keep");
    await context.expect.poll(() => newest(page), { timeout: 5000 }).toBe("Order placed $46,900 4,218,909");
    context.expect(await text(page, "[data-way=out] small")).toBe("Freight billed");
    await page.mouse.move(2, 500);
    await context.expect.poll(() => page.locator("[data-way=out] small").allTextContents(), { timeout: 5000 }).toEqual(["Invoice opened", "Low risk", "+1 order"]);
    await context.expect.poll(() => still(page, ".relay"), { timeout: 5000 }).toBe(true);
    await page.waitForTimeout(1000);
    context.expect(await still(page, ".relay")).toBe(true);
    context.expect(await newest(page)).toBe("Order placed $46,900 4,218,909");
  });

  test("the service that is pointed at writes next", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    await page.hover('.app:has-text("Payments")');
    await context.expect.poll(() => newest(page), { timeout: 5000 }).toBe("Payment settled $46,900 4,218,909");
  });

  test("a service that is writing already is not asked again", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    await page.hover(".keep");
    await context.expect.poll(() => text(page, '.app:has-text("Payments") small'), { timeout: 8000 }).toBe("Writing");
    await page.hover('.app:has-text("Payments")');
    await context.expect.poll(() => newest(page), { timeout: 5000 }).toBe("Payment settled $46,900 4,218,910");
    await context.expect.poll(() => newest(page), { timeout: 5000 }).toBe("Shipment left Hamburg 4,218,911");
  });

  test("a server that is lost takes nothing with it", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    const lines = () => page.locator(".keep li small").allTextContents();
    const before = await lines();
    await page.hover(".hub");
    await context.expect.poll(() => text(page, ".hub-name"), { timeout: 5000 }).toBe("Server lost");
    await context.expect.poll(() => text(page, ".keep-bar .says"), { timeout: 1000 }).toBe("All 4,218,908 still here");
    context.expect(await lines()).toEqual(before);
    const { x, y, width, height } = (await page.locator(".hub-name").boundingBox()) ?? { x: 0, y: 0, width: 0, height: 0 };
    await page.mouse.move(x + width / 2, y + height / 2, { steps: 8 });
    await page.mouse.move(2, 500);
    await context.expect.poll(() => text(page, ".hub-name"), { timeout: 5000 }).toBe("Pipberry");
    await page.waitForTimeout(600);
    context.expect(await text(page, ".hub-name")).toBe("Pipberry");
    context.expect(await lines()).toEqual(before);
  });

  test("the race is run once each time, and stands as it was before", async (context) => {
    const page = await open(context);
    const card = "#features .clip";
    await show(page, card);
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(700);
    const before = await page.locator(".finish").screenshot();
    await page.hover(card);
    await context.expect.poll(() => clock(page), { timeout: 5000 }).toBeLessThan(5);
    await context.expect.poll(() => page.isVisible(`${card}[data-running]`)).toBe(true);
    await page.mouse.move(2, 2);
    await context.expect.poll(() => clock(page), { timeout: 15_000 }).toBe(47);
    await context.expect.poll(async () => same(before, await page.locator(".finish").screenshot()), { timeout: 5000 }).toBe(true);
    await page.hover(card);
    await context.expect.poll(() => clock(page), { timeout: 5000 }).toBeLessThan(47);
  });

  test("a film plays to its end, once each time", async (context) => {
    const page = await open(context);
    const card = "#evidence .clip";
    await show(page, card);
    await page.waitForLoadState("networkidle");
    context.expect(await film(page, card)).toEqual({ at: 0, plays: false, ended: false });
    await page.hover(card);
    await context.expect.poll(async () => (await film(page, card)).at, { timeout: 10_000 }).toBeGreaterThan(0.3);
    await page.mouse.move(2, 2);
    await context.expect.poll(async () => (await film(page, card)).ended, { timeout: 30_000 }).toBe(true);
    await page.hover(card);
    await context.expect.poll(async () => (await film(page, card)).plays, { timeout: 5000 }).toBe(true);
  });

  test("the text next to a film goes along", async (context) => {
    const page = await open(context);
    const card = page.locator("#evidence .clip");
    const left = card.locator("[data-track]").first();
    await show(page, "#evidence .clip");
    const [end, seen] = [await left.textContent(), new Set<string | null>()];
    await card.hover();
    await context.expect
      .poll(
        async () => {
          seen.add(await left.textContent());
          return (await film(page, "#evidence .clip")).ended;
        },
        { timeout: 30_000, interval: 100 },
      )
      .toBe(true);
    context.expect(seen.size).toBeGreaterThan(3);
    await context.expect.poll(() => left.textContent()).toBe(end);
  });

  test("an act of the story plays, and ends in a picture that stays", async (context) => {
    const page = await open(context);
    await show(page, ".stage");
    context.expect(await act(page)).toBeUndefined();
    await page.hover('.acts button:has-text("Takeover")');
    await context.expect.poll(() => act(page), { timeout: 5000 }).toBe("Takeover");
    await page.waitForTimeout(3000);
    await context.expect.poll(() => still(page, ".scene"), { timeout: 20_000 }).toBe(true);
    await page.waitForTimeout(3000);
    context.expect(await still(page, ".scene")).toBe(true);
    context.expect(await act(page)).toBe("Takeover");
  });

  test("a bug says what it breaks", async (context) => {
    const page = await open(context);
    await show(page, ".bugs");
    const name = await text(page, ".bug-list button:nth-child(4) span:not(.lit)");
    await page.hover(".bug-list button:nth-child(4)");
    await context.expect.poll(() => page.locator(".bug-name code").allTextContents()).toEqual([name]);
  });
});

describe.concurrent("without a pointer", () => {
  test("a finger sees a film once when it comes by, and again for a tap", async (context) => {
    const page = await open(context, "", phone);
    const card = "#evidence .clip";
    await show(page, card);
    await context.expect.poll(async () => (await film(page, card)).ended, { timeout: 30_000 }).toBe(true);
    await page.waitForTimeout(500);
    context.expect((await film(page, card)).ended).toBe(true);
    await page.tap(`${card} video`);
    await context.expect.poll(async () => (await film(page, card)).plays, { timeout: 5000 }).toBe(true);
  });

  test("a finger makes a service write", async (context) => {
    const page = await open(context, "", phone);
    await page.waitForSelector(".relay.ready");
    await show(page, ".relay");
    await context.expect.poll(() => newest(page), { timeout: 10_000 }).toContain("4,218,909");
    await context.expect.poll(() => still(page, ".relay"), { timeout: 15_000 }).toBe(true);
    const [, n] = /4,218,9(\d\d)$/.exec(await newest(page)) ?? [];
    await page.tap('.app:has-text("Logistics")');
    await context.expect.poll(() => newest(page), { timeout: 5000 }).toMatch(new RegExp(`^Shipment left .* 4,218,9${Number(n) + 1}$`));
  });

  test("a keyboard makes a service write", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    await page.focus('.app:has-text("Logistics")');
    await page.keyboard.press("Enter");
    await context.expect.poll(() => newest(page), { timeout: 5000 }).toBe("Shipment left Hamburg 4,218,909");
  });

  test("a keyboard makes a card move, and opens and closes the menus", async (context) => {
    const page = await open(context);
    await page.focus("#features .card:nth-of-type(4) h3 a");
    await page.keyboard.press("Tab");
    const lively = () => page.evaluate(() => document.activeElement?.closest("[data-live]")?.hasAttribute("data-on"));
    await context.expect.poll(lively).toBe(true);
    await page.waitForSelector("astro-island:not([ssr]) > .nav");
    const menu = page.locator('.nav button:has-text("Protocol")');
    await menu.focus();
    await page.keyboard.press("Enter");
    await context.expect.poll(() => page.locator(".nav-panel").count()).toBe(1);
    await page.keyboard.press("Tab");
    context.expect(await page.evaluate(() => document.activeElement?.closest(".nav-panel") !== null)).toBe(true);
    await page.keyboard.press("Escape");
    await context.expect.poll(() => page.locator(".nav-panel").count()).toBe(0);
    context.expect(await menu.evaluate((el) => el === document.activeElement)).toBe(true);
  });

  test("the search opens, finds and leads somewhere", async (context) => {
    const page = await open(context);
    await page.keyboard.press("ControlOrMeta+k");
    await page.waitForSelector("#starlight__search input");
    await context.expect.poll(() => page.evaluate(() => document.activeElement?.matches("#starlight__search input"))).toBe(true);
    await page.keyboard.type("fenced writer");
    await page.waitForSelector(".pagefind-ui__result-link");
    context.expect(await page.locator(".pagefind-ui__results").innerText()).not.toContain("Copy as Markdown");
    await page.locator(".pagefind-ui__result-link").first().click();
    await page.waitForURL(/\/pipberry\/.+\//);
  });

  test("who asks for less motion gets none, and all of the content", async (context) => {
    const page = await open(context, "", { ...desk, reducedMotion: "reduce" });
    await page.waitForSelector(".relay.ready");
    await page.waitForTimeout(700);
    await page.hover(".hub");
    context.expect(await still(page, ".relay")).toBe(true);
    await page.click('.app:has-text("Checkout")');
    await context.expect.poll(() => newest(page)).toBe("Order placed $46,900 4,218,909");
    await show(page, "#features .clip");
    await page.hover("#features .clip");
    await page.waitForTimeout(700);
    context.expect(await still(page, ".finish")).toBe(true);
    await show(page, "#evidence .clip");
    await page.hover("#evidence .clip");
    await page.waitForTimeout(1000);
    context.expect(await film(page, "#evidence .clip")).toEqual({ at: 0, plays: false, ended: false });
    await show(page, ".stage");
    await page.hover('.acts button:has-text("Fenced")');
    await context.expect.poll(() => act(page)).toBe("Fenced");
    await context.expect.poll(() => still(page, ".stage"), { timeout: 10_000 }).toBe(true);
  });

  test("a page without scripts is all there", async (context) => {
    const page = await open(context, "", { ...desk, javaScriptEnabled: false });
    for (const part of ["#features", "#evidence", "#demo", "#use", "#cost", "#limits"]) context.expect(await page.isVisible(`${part} h2`)).toBe(true);
    context.expect(await page.locator(".foot nav a").count()).toBeGreaterThan(20);
  });
});

describe.concurrent("what can be pressed", () => {
  test("copies what it stands next to", async (context) => {
    const page = await open(context);
    const copied = () => page.evaluate(() => navigator.clipboard.readText());
    await page.click(".lead [data-copy]");
    await context.expect.poll(copied).toBe("brew install jackeddisciple/tap/pipberry");
    await page.goto(new URL("sdk/", page.url()).href);
    await page.click("[data-copy-page]");
    await context.expect.poll(copied).toMatch(/^# Go SDK\n/);
  });

  test("a price is the one of the cost page", async (context) => {
    const page = await open(context);
    await show(page, ".cost");
    await page.click('.pick label:has-text("25 ms")');
    await page.click('.pick label:has-text("64")');
    const dollars = `$${spend.dollars["25ms"]?.[0]?.toLocaleString("en-US")}`;
    await context.expect.poll(() => text(page, ".price b"), { timeout: 5000 }).toBe(dollars);
  });

  test("the recording goes to the chapter", async (context) => {
    const page = await open(context);
    await show(page, ".demo");
    await page.waitForSelector(".player .ap-player");
    const shrink = chapters(cast, script).find((c) => c.name === "Shrink it");
    await page.click('.chapters button:has-text("Shrink it")');
    await context.expect.poll(() => text(page, ".demo-says"), { timeout: 10_000 }).toContain(shrink?.says);
  });

  test("a tab shows its code", async (context) => {
    const page = await open(context);
    await show(page, ".window");
    await page.click('.window [role=tab]:has-text("HTTP")');
    await context.expect.poll(() => page.isVisible('.panels .on:has-text("LogService/Produce")')).toBe(true);
  });
});
