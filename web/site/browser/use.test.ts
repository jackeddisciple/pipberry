import type { Page, Route } from "playwright-core";
import { describe, type TestContext, test } from "vitest";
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
/** Keeps a record of what something says from now on. Some of it is gone before it can be asked for from here. */
const listen = async (page: Page, what: string) => {
  const said = await page
    .locator(what)
    .first()
    .evaluateHandle((el) => {
      const said = [el.textContent];
      const note = () => el.textContent && el.textContent !== said.at(-1) && said.push(el.textContent);
      new MutationObserver(note).observe(el, { subtree: true, childList: true, characterData: true });
      return said;
    });
  return () => said.jsonValue();
};
/** Counts from now on how often a part of the page begins to move. */
const begins = async (page: Page, part: string) => {
  const times = await page
    .locator(part)
    .first()
    .evaluateHandle((el) => {
      const times: number[] = [];
      el.addEventListener("live", (e) => (e as CustomEvent<boolean>).detail && times.push(performance.now()));
      return times;
    });
  return async () => (await times.jsonValue()).length;
};
/** Lets a part of the page that somebody has come by have its turn. */
const turn = async (context: TestContext, page: Page, part: string) => {
  await page.locator(`${part}[data-on]`).first().waitFor();
  await page.locator(`${part}:not([data-on], [data-told], [data-running])`).first().waitFor();
  await context.expect.poll(() => still(page, part)).toBe(true);
};
/** The newest line of the bucket at the top of the page. */
const newest = async (page: Page) => (await page.locator(".keep li.fresh > div > *").allTextContents()).join(" ").trim();
/** How many ms the clock of the race shows. */
const clock = async (page: Page) => Number.parseFloat((await text(page, "[data-clock]")) ?? "");
const act = (page: Page) => page.evaluate(() => document.querySelector(".acts [aria-current] strong")?.textContent);

describe.concurrent("whoever comes by sees it move once", () => {
  const card = (n: number) => `#features .card:nth-of-type(${n})`;
  const [race, failover, upload, restart, readers, belt, spans, speaks] = [card(1), card(2), card(3), card(4), card(5), card(6), card(7), card(8)];

  test.for([".glass", ".scene", race, failover, upload, restart, readers, belt, spans, speaks, ".bug", "#evidence .clip", ".start [data-live]"])(
    "%s, and again for a pointer",
    async (part, context) => {
      const page = await open(context);
      const times = await begins(page, part);
      await show(page, part);
      await turn(context, page, part);
      await page.waitForTimeout(500);
      context.expect(await times()).toBe(1);
      await page.hover(part);
      await context.expect.poll(times).toBe(2);
    },
  );

  /** Stops the story of a card at its very end. */
  const end = (page: Page, card: string) =>
    page.locator(card).evaluate((el) => {
      el.setAttribute("data-told", "");
      const parts = el.getAnimations({ subtree: true });
      for (const part of parts) {
        part.pause();
        part.currentTime = Number(part.effect?.getComputedTiming().endTime) - 0.1;
      }
      return parts.length;
    });
  /** Where each part of a card is, how large, and in which colors. What moves is drawn less sharp, so pictures do not tell. */
  const places = (page: Page, card: string) =>
    page.locator(`${card} .art :not(g, .sent *)`).evaluateAll((parts) =>
      parts.flatMap((part) => {
        const { x, y, width, height } = part.getBoundingClientRect();
        const { opacity, visibility, fill, backgroundColor } = getComputedStyle(part);
        return [x, y, width, height, 255 * Number(opacity), 255 * Number(visibility === "visible"), ...(fill + backgroundColor).split(/[^\d.]+/).map(Number)];
      }),
    );

  test.for([upload, restart, readers, spans])("%s ends as it is drawn", async (card, context) => {
    const page = await open(context);
    await show(page, card);
    await turn(context, page, card);
    const drawn = await places(page, card);
    context.expect(await end(page, card)).toBeGreaterThan(0);
    const ends = await places(page, card);
    context.expect(ends).toHaveLength(drawn.length);
    context.expect(Math.max(...ends.map((n, i) => Math.abs(n - (drawn[i] ?? 0))))).toBeLessThan(1);
  });

  test("what is kept and what is not go on by one round", async (context) => {
    const page = await open(context);
    await show(page, belt);
    await turn(context, page, belt);
    const drawn = await page.locator(`${belt} .art`).screenshot();
    context.expect(await end(page, belt)).toBe(1);
    context.expect(await same(drawn, await page.locator(`${belt} .art`).screenshot())).toBe(true);
  });

  test("but not before the berry of the heading is where it belongs", async (context) => {
    const page = await open(context, "", { ...desk, viewport: { width: 1440, height: 1200 } });
    const times = await begins(page, ".glass");
    await page.waitForSelector("h1.playing");
    await page.waitForTimeout(1500);
    context.expect(await page.locator("h1.playing").count()).toBe(1);
    context.expect(await times()).toBe(0);
    await page.waitForSelector("h1.begun:not(.playing)");
    await context.expect.poll(times).toBe(1);
  });

  test("but not whoever only scrolls past", async (context) => {
    const page = await open(context);
    const times = await begins(page, race);
    await page.waitForLoadState("networkidle");
    await page.locator(race).evaluate(async (el) => {
      el.scrollIntoView({ block: "center", behavior: "instant" });
      for (let i = 0; i < 4; i++) await new Promise(requestAnimationFrame);
      scrollBy({ top: 2500, behavior: "instant" });
    });
    await page.waitForTimeout(700);
    context.expect(await times()).toBe(0);
  });

  test.for(["#demo", "#cost", "#limits"])("%s moves for nobody but whoever uses it", async (part, context) => {
    const page = await open(context);
    await show(page, part);
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(700);
    context.expect(await still(page, "body")).toBe(true);
  });
});

describe.concurrent("the numbers", () => {
  const strip = (page: Page) =>
    page.locator("[data-strip]").evaluate((el) => {
      const [first, second] = [...el.querySelectorAll("ul")].map((ul) => ({ x: ul.getBoundingClientRect().x, width: ul.offsetWidth }));
      const { a, b } = new DOMMatrix(getComputedStyle(el.querySelector(".walker") as Element).transform);
      return { first, second, room: el.clientWidth, lean: (Math.atan2(b, a) * 180) / Math.PI };
    });
  /** How many px they go to the left in half a second. */
  const goes = async (page: Page) => {
    const [before, , after] = [await strip(page), await page.waitForTimeout(500), await strip(page)];
    const [from, to, round] = [before.first?.x ?? 0, after.first?.x ?? 0, after.first?.width ?? 1];
    return (from - to + round) % round;
  };
  const rest = (context: TestContext, page: Page) => context.expect.poll(() => goes(page)).toBeLessThan(0.5);
  const go = (context: TestContext, page: Page) => context.expect.poll(() => goes(page)).toBeGreaterThan(10);
  const come = async (context: TestContext, how = desk) => {
    const page = await open(context, "", how);
    await show(page, "[data-strip]");
    await go(context, page);
    return page;
  };

  test.for([360, 1440, 2560])("go by without a seam, %i px wide", async (width, context) => {
    const page = await come(context, { ...desk, viewport: { width, height: 900 } });
    const { first, second, room } = await strip(page);
    await context.expect.poll(async () => new Set(await page.locator("[data-strip] ul").allTextContents()).size).toBe(1);
    context.expect((second?.x ?? 0) - (first?.x ?? 0)).toBeCloseTo(first?.width ?? 0, 1);
    context.expect(first?.width).toBeGreaterThanOrEqual(room);
    context.expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  });

  test("stop for a pointer, and the berry on them with it", async (context) => {
    const page = await come(context);
    const leans = [];
    for (let i = 0; i < 8; i++) leans.push((await strip(page)).lean, await page.waitForTimeout(70));
    context.expect(Math.max(...leans.map(Number).filter(Number.isFinite))).toBeGreaterThan(5);
    await page.hover("[data-strip]");
    await rest(context, page);
    context.expect(Math.abs((await strip(page)).lean)).toBeLessThan(0.5);
    await page.mouse.move(2, 2);
    await go(context, page);
  });

  test("can be held", async (context) => {
    const page = await come(context);
    const button = page.getByRole("button", { name: "Hold the numbers" });
    await button.click();
    await rest(context, page);
    context.expect(await button.getAttribute("aria-pressed")).toBe("true");
    await button.click();
    await go(context, page);
  });

  test("bring what a keyboard has reached to the middle", async (context) => {
    const page = await come(context);
    await page.focus(".hold");
    await page.keyboard.press("Shift+Tab");
    await rest(context, page);
    const { left, right } = await page.evaluate(() => document.activeElement?.getBoundingClientRect() ?? { left: 0, right: 0 });
    context.expect(Math.abs((left + right) / 2 - 720)).toBeLessThan(2);
    await page.keyboard.press("Tab");
    await go(context, page);
  });

  test("can be pulled along, and whoever pulls does not mean the link", async (context) => {
    const page = await come(context);
    const address = page.url();
    const { x, y, width, height } = (await page.locator("[data-strip]").boundingBox()) ?? { x: 0, y: 0, width: 0, height: 0 };
    await page.mouse.move(x + width * 0.7, y + height * 0.6);
    await rest(context, page);
    const before = (await strip(page)).first?.x ?? 0;
    await page.mouse.down();
    await page.mouse.move(x + width * 0.7 + 120, y + height * 0.6, { steps: 6 });
    const { first } = await strip(page);
    const round = first?.width ?? 1;
    context.expect(((first?.x ?? 0) - before + round) % round).toBeCloseTo(120, 0);
    await page.mouse.up();
    await page.waitForTimeout(300);
    context.expect(page.url()).toBe(address);
  });

  test.for([
    ["asks for less motion", { reducedMotion: "reduce" }],
    ["has no scripts", { javaScriptEnabled: false }],
  ] as const)("stand side by side for who %s", async ([, how], context) => {
    const page = await open(context, "", { ...desk, ...how });
    const { x, width } = (await page.locator(".numbers li:visible").last().boundingBox()) ?? { x: 0, width: 0 };
    context.expect(await page.locator(".numbers li:visible").count()).toBe(4);
    context.expect(x + width).toBeLessThanOrEqual(1440);
    context.expect(await page.locator(".walker:visible, .hold:visible").count()).toBe(0);
  });
});

describe.concurrent("the berry of the logo", () => {
  const says = "Your log lives in a bucket. And nowhere else.";
  const goes = (page: Page) => page.waitForSelector("h1.playing");
  const rests = (page: Page) => page.waitForSelector("h1.begun:not(.playing)");
  /** How far the berry is from the middle of the u, in widths of that letter. */
  const off = (page: Page) =>
    page.evaluate(() => {
      const [word, berry] = [document.querySelector(".part")?.firstChild as Text, document.querySelector("h1 .pip svg")?.getBoundingClientRect()];
      const range = document.createRange();
      range.setStart(word, word.data.indexOf("u"));
      range.setEnd(word, word.data.indexOf("u") + 1);
      const u = range.getBoundingClientRect();
      return berry ? Math.hypot((berry.left + berry.right - u.left - u.right) / 2, Math.max(0, berry.bottom - u.bottom)) / u.width : Number.NaN;
    });

  test.for([
    ["a desk", desk],
    ["a phone", phone],
  ] as const)("goes over the heading when the page opens on %s, and stays in the bucket", async ([, how], context) => {
    const page = await open(context, "", how);
    await goes(page);
    context.expect(await page.locator(".brand[data-away]").count()).toBe(1);
    context.expect(await page.getByRole("heading", { level: 1, name: says, exact: true }).count()).toBe(1);
    await rests(page);
    context.expect(await page.locator(".cast, .flies, [data-away]").count()).toBe(0);
    context.expect(await off(page)).toBeLessThan(0.1);
    await context.expect.poll(() => still(page, ".hero-text")).toBe(true);
    context.expect(await page.getByRole("heading", { level: 1, name: says, exact: true }).count()).toBe(1);
  });

  test("goes again for whoever points at the heading, and the bar keeps its own", async (context) => {
    const page = await open(context);
    await rests(page);
    await page.hover("h1");
    await goes(page);
    context.expect(await page.locator(".brand[data-away]").count()).toBe(0);
    await rests(page);
    await page.waitForTimeout(500);
    context.expect(await page.locator("h1.playing").count()).toBe(0);
  });

  test("comes from the bar for whoever has the pointer on the heading already", async (context) => {
    const page = await open(context);
    await page.mouse.move(720, 250);
    await page.reload({ waitUntil: "load" });
    await page.mouse.move(724, 254);
    await goes(page);
    context.expect(await page.locator(".brand[data-away]").count()).toBe(1);
  });

  test("goes again for a finger", async (context) => {
    const page = await open(context, "", phone);
    await rests(page);
    await page.tap("h1");
    await goes(page);
    await rests(page);
  });

  test("moves letters that stand where the real ones do", async (context) => {
    const page = await open(context);
    await rests(page);
    await page.addStyleTag({ content: ".pip { opacity: 0 }" });
    const before = await page.locator("h1").screenshot();
    await page.evaluate(() => {
      window.requestAnimationFrame = () => 0;
    });
    await page.hover("h1");
    await goes(page);
    context.expect(await same(before, await page.locator("h1").screenshot())).toBe(true);
  });

  test("is back in the bucket as soon as nobody sees it, or the page gets another width", async (context) => {
    const page = await open(context);
    await goes(page);
    await show(page, "#cost");
    await rests(page);
    context.expect(await page.locator(".cast, .flies, [data-away]").count()).toBe(0);
    await show(page, "h1");
    await page.hover("h1");
    await goes(page);
    await page.setViewportSize({ width: 700, height: 900 });
    await rests(page);
    context.expect(await off(page)).toBeLessThan(0.1);
  });

  test("waits until somebody looks at the page", async (context) => {
    const page = await open(context, "404.html");
    await page.addInitScript(() => {
      Object.defineProperty(document, "hidden", { configurable: true, value: true });
    });
    await page.goto(new URL("./", page.url()).href);
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(1000);
    context.expect(await page.locator("h1:is(.playing, .begun)").count()).toBe(0);
    await page.evaluate(() => {
      Object.defineProperty(document, "hidden", { value: false });
      document.dispatchEvent(new Event("visibilitychange"));
    });
    await goes(page);
  });

  test("just sits there for who asks for less motion", async (context) => {
    const page = await open(context, "", { ...desk, reducedMotion: "reduce" });
    context.expect(await page.isVisible("h1 .pip")).toBe(true);
    await page.hover("h1");
    await page.waitForTimeout(1000);
    context.expect(await page.locator("h1.playing").count()).toBe(0);
    context.expect(await off(page)).toBeLessThan(0.1);
    context.expect(await still(page, ".hero-text")).toBe(true);
  });
});

describe.concurrent("whoever points at something sees it move", () => {
  test("events reach the bucket, and then the other services", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    context.expect(await newest(page)).toBe("Shipment left Singapore 4,218,908");
    const seen = await page.locator(".relay").evaluateHandle((el) => {
      const seen: string[] = [];
      const note = () => {
        const now = [".keep li.fresh small", "[data-way=out] small"].map((what) => el.querySelector(what)?.textContent).join(" ");
        if (now !== seen.at(-1)) seen.push(now);
      };
      new MutationObserver(note).observe(el, { subtree: true, childList: true, characterData: true, attributes: true });
      return seen;
    });
    const checkout = await listen(page, '.app:has-text("Checkout") small');
    await page.hover(".keep");
    await context.expect.poll(checkout).toContain("Writing");
    await page.mouse.move(2, 500);
    await context.expect.poll(() => page.locator("[data-way=out] small").allTextContents()).toEqual(["Invoice opened", "Low risk", "+1 order"]);
    const all = await seen.jsonValue();
    context.expect(all).toContain("4,218,909 Freight billed");
    context.expect(all.indexOf("4,218,909 Freight billed")).toBeLessThan(all.indexOf("4,218,909 Invoice opened"));
    await context.expect.poll(() => still(page, ".relay")).toBe(true);
    await page.waitForTimeout(1000);
    context.expect(await still(page, ".relay")).toBe(true);
    context.expect(await newest(page)).toBe("Order placed $46,900 4,218,909");
  });

  test("the service that is pointed at writes next", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    await page.hover('.app:has-text("Payments")');
    await context.expect.poll(() => newest(page)).toBe("Payment settled $46,900 4,218,909");
  });

  test("a service that is writing already is not asked again", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    const payments = await listen(page, '.app:has-text("Payments") small');
    await page.hover(".keep");
    await context.expect.poll(payments).toContain("Writing");
    await page.hover('.app:has-text("Payments")');
    await context.expect.poll(() => newest(page)).toBe("Payment settled $46,900 4,218,910");
    await context.expect.poll(() => newest(page)).toBe("Shipment left Hamburg 4,218,911");
  });

  test("a server that is lost takes nothing with it", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    const lines = () => page.locator(".keep li small").allTextContents();
    const before = await lines();
    const [server, bucket] = [await listen(page, ".hub-name"), await listen(page, ".keep-bar > span")];
    await page.hover(".hub");
    await context.expect.poll(server).toContain("Server lost");
    const { x, y, width, height } = (await page.locator(".hub-name").boundingBox()) ?? { x: 0, y: 0, width: 0, height: 0 };
    await page.mouse.move(x + width / 2, y + height / 2, { steps: 8 });
    await page.mouse.move(2, 500);
    await context.expect.poll(async () => (await server()).at(-1)).toBe("Pipberry");
    await page.waitForTimeout(600);
    context.expect(await server()).toEqual(["Pipberry", "Server lost", "Replaced", "Pipberry"]);
    context.expect(await bucket()).toEqual(["4,218,908 events", "All 4,218,908 still here", "4,218,908 events"]);
    context.expect(await lines()).toEqual(before);
  });

  test("the race is run once each time, and stands as it was before", async (context) => {
    const page = await open(context);
    const card = "#features .clip";
    await show(page, card);
    await turn(context, page, card);
    const before = await page.locator(".finish").screenshot();
    const times = await listen(page, "[data-clock]");
    const late = await page.locator(card).evaluateHandle((el) => {
      const late: number[] = [];
      const [clock, racer] = ["[data-clock]", ".late"].map((what) => el.querySelector(what) as Element);
      const look = () => {
        if (clock && racer && getComputedStyle(racer).visibility === "visible") late.push(Number.parseFloat(clock.textContent));
        requestAnimationFrame(look);
      };
      look();
      return late;
    });
    await page.hover(card);
    await page.waitForSelector(`${card}[data-running]`);
    await page.mouse.move(2, 2);
    await context.expect.poll(() => clock(page)).toBe(47);
    const [, ...shown] = await times();
    context.expect(Math.min(...shown.map(Number.parseFloat))).toBeLessThan(5);
    // Whoever comes too late is not seen while the picture goes back to its beginning.
    const ran = await late.jsonValue();
    context.expect(ran.length).toBeGreaterThan(0);
    context.expect(ran).toEqual(ran.toSorted((a, b) => a - b));
    await context.expect.poll(async () => same(before, await page.locator(".finish").screenshot())).toBe(true);
    await page.hover(card);
    await context.expect.poll(() => clock(page)).toBeLessThan(47);
  });

  test("a film plays to its end, once each time", async (context) => {
    const page = await open(context);
    const card = "#evidence .clip";
    await show(page, card);
    await context.expect.poll(async () => (await film(page, card)).ended).toBe(true);
    await page.hover(card);
    await context.expect.poll(async () => (await film(page, card)).plays).toBe(true);
    await page.mouse.move(2, 2);
    await context.expect.poll(async () => (await film(page, card)).ended).toBe(true);
    await page.hover(card);
    await context.expect.poll(async () => (await film(page, card)).plays).toBe(true);
  });

  test("the text next to a film goes along", async (context) => {
    const page = await open(context);
    const card = "#evidence .clip";
    await show(page, card);
    const events = await listen(page, `${card} [data-track]`);
    const [end] = await events();
    await page.hover(card);
    await context.expect.poll(async () => (await film(page, card)).ended).toBe(true);
    context.expect(new Set(await events()).size).toBeGreaterThan(3);
    await context.expect.poll(async () => (await events()).at(-1)).toBe(end);
  });

  test("an act of the story plays, and ends in a picture that stays", async (context) => {
    const page = await open(context);
    await show(page, ".stage");
    await page.hover('.acts button:has-text("Takeover")');
    await context.expect.poll(() => act(page)).toBe("Takeover");
    await page.waitForTimeout(3000);
    await context.expect.poll(() => still(page, ".scene")).toBe(true);
    await page.waitForTimeout(3000);
    context.expect(await still(page, ".scene")).toBe(true);
    context.expect(await act(page)).toBe("Takeover");
  });

  test("a request is seen on its whole way to the store", async (context) => {
    const page = await open(context);
    await show(page, ".scene");
    await turn(context, page, ".scene");
    const way = page.evaluate(
      () =>
        new Promise<{ head: number; seen: number }[]>((yes) => {
          const way: { head: number; seen: number }[] = [];
          const look = () => {
            const comet = document.querySelector(".comet");
            if (comet) {
              const { strokeDasharray, strokeDashoffset, opacity } = getComputedStyle(comet);
              way.push({ head: Number.parseFloat(strokeDasharray) - Number.parseFloat(strokeDashoffset), seen: Number(opacity) });
            } else if (way.length) return yes(way);
            requestAnimationFrame(look);
          };
          look();
        }),
    );
    await page.click('.acts button:has-text("Commit")');
    const between = (await way).filter(({ head }) => head > 0.35 && head < 0.85);
    context.expect(between.length).toBeGreaterThan(3);
    for (const { seen } of between) context.expect(seen).toBeGreaterThan(0.9);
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
    await context.expect.poll(async () => (await film(page, card)).ended).toBe(true);
    await page.waitForTimeout(500);
    context.expect((await film(page, card)).ended).toBe(true);
    await page.tap(`${card} video`);
    await context.expect.poll(async () => (await film(page, card)).plays).toBe(true);
  });

  test("a finger makes a service write", async (context) => {
    const page = await open(context, "", phone);
    await page.waitForSelector(".relay.ready");
    await show(page, ".relay");
    await context.expect.poll(() => newest(page)).toContain("4,218,909");
    await context.expect.poll(() => still(page, ".relay")).toBe(true);
    const [, n] = /4,218,9(\d\d)$/.exec(await newest(page)) ?? [];
    await page.tap('.app:has-text("Logistics")');
    await context.expect.poll(() => newest(page)).toMatch(new RegExp(`^Shipment left .* 4,218,9${Number(n) + 1}$`));
  });

  test("a keyboard makes a service write", async (context) => {
    const page = await open(context);
    await page.waitForSelector(".relay.ready");
    await page.focus('.app:has-text("Logistics")');
    await page.keyboard.press("Enter");
    // Whoever has the focus is looked on by the story too, so another service may have begun. Unasked, this one comes third.
    await context.expect.poll(() => newest(page)).toMatch(/^Shipment left Hamburg 4,218,9(09|10)$/);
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
    await context.expect.poll(() => still(page, ".stage")).toBe(true);
  });

  test("a page without scripts is all there", async (context) => {
    const page = await open(context, "", { ...desk, javaScriptEnabled: false });
    for (const part of ["#features", "#evidence", "#demo", "#use", "#cost", "#limits"]) context.expect(await page.isVisible(`${part} h2`)).toBe(true);
    context.expect(await page.isVisible("h1 .pip")).toBe(true);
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
    await context.expect.poll(() => text(page, ".price b")).toBe(dollars);
  });

  test("the recording goes to the chapter", async (context) => {
    const page = await open(context);
    await show(page, ".demo");
    await page.waitForSelector(".player .ap-player");
    const shrink = chapters(cast, script).find((c) => c.name === "Shrink it");
    await page.click('.chapters button:has-text("Shrink it")');
    await context.expect.poll(() => text(page, ".demo-says")).toContain(shrink?.says);
  });

  test("a tab shows its code", async (context) => {
    const page = await open(context);
    await show(page, ".window");
    for (const [tab, code] of [
      ["TypeScript", "createClient"],
      ["HTTP", "LogService/Produce"],
    ]) {
      await page.click(`.window [role=tab]:has-text("${tab}")`);
      await context.expect.poll(() => page.isVisible(`.panels .on:has-text("${code}")`)).toBe(true);
    }
  });

  test("every tab has room on a phone", async (context) => {
    const page = await open(context, "", { ...phone, viewport: { width: 360, height: 780 } });
    await show(page, ".window");
    const [bar, ...tabs] = await page.locator(".window-bar, .window-bar [role=tab]").evaluateAll((all) => all.map((el) => el.getBoundingClientRect().right));
    context.expect(tabs).toHaveLength(4);
    context.expect(Math.max(...tabs)).toBeLessThan(bar ?? 0);
  });
});

describe.concurrent("the page of the playground", () => {
  const at = "https://play.example.com";
  /** The page as it is built when the docs name this address, and what the playground there was asked. */
  const built = async (context: TestContext, address: string, answer?: Parameters<Route["fulfill"]>[0]) => {
    const page = await open(context, "install/");
    const asked: string[] = [];
    await page.route("**/playground/", async (route) => {
      const response = await route.fetch();
      await route.fulfill({ response, body: (await response.text()).replace(/data-at(="[^"]*")?/, `data-at="${address}"`) });
    });
    await page.route(`${at}/**`, (route) => {
      asked.push(route.request().url());
      return route.fulfill({ headers: { "access-control-allow-origin": "*" }, ...answer });
    });
    await page.goto(new URL("../playground/", page.url()).href);
    await page.waitForLoadState("networkidle");
    return { page, asked };
  };

  test("says nothing of one that is not there", async (context) => {
    const { page, asked } = await built(context, "");
    context.expect(await page.locator(".open").count()).toBe(1);
    context.expect(await page.isVisible(".open")).toBe(false);
    context.expect(asked).toEqual([]);
  });

  test("says how the open one is", async (context) => {
    const { page, asked } = await built(context, at, { json: { tokens: 13, left: 187, until: "2026-12-30T00:00:00Z" } });
    await page.locator(".open").waitFor();
    context.expect(await page.locator(".open").innerText()).toBe("Open, with 187 of 200 tokens left until midnight UTC");
    context.expect(asked).toEqual([`${at}/status`]);
  });

  test("says so if the open one does not answer", async (context) => {
    const { page } = await built(context, at, { body: "<title>Error 1033</title>" });
    await page.locator(".open").waitFor();
    context.expect(await page.locator(".open").innerText()).toBe("Not answering right now");
  });
});

describe.concurrent("the list of pages shows where somebody is", () => {
  const here = (page: Page) =>
    page.locator("#starlight__sidebar [aria-current]").evaluate((el) => {
      const [link, list] = [el.getBoundingClientRect(), el.closest("#starlight__sidebar")?.getBoundingClientRect()];
      return list && link.height > 0 && link.top >= list.top && link.bottom <= list.bottom && el.textContent;
    });

  test("who came by the menu at the top", async (context) => {
    const page = await open(context, "install/");
    context.expect(await here(page)).toBe("Install");
    await page.click('.nav > a:has-text("Releases")');
    await page.waitForURL("**/releases/");
    context.expect(await here(page)).toBe("All releases");
  });

  test("who has a phone", async (context) => {
    const page = await open(context, "releases/v0.0.1/", phone);
    await page.tap(".sl-menu-button");
    await context.expect.poll(() => here(page)).toBe("v0.0.1");
  });

  test("but it stays where it was left", async (context) => {
    const page = await open(context, "install/");
    const list = page.locator("#starlight__sidebar");
    await list.evaluate((el) => el.scrollTo(0, 300));
    const link = page.locator("#starlight__sidebar li a", { hasText: "Read protocol" });
    await link.click();
    await page.waitForURL("**/protocols/read/");
    context.expect(await list.evaluate((el) => el.scrollTop)).toBe(300);
  });
});
