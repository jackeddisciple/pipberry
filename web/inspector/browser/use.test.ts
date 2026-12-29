import { existsSync, readdirSync, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import type { AxeResults } from "axe-core";
import type { Page } from "playwright-core";
import { describe, inject, test } from "vitest";
import { browsers, chosen, desk, entries, open, phone } from "./open.ts";

const axe = readFileSync(createRequire(import.meta.url).resolve("axe-core/axe.min.js"), "utf8");
const kept = readdirSync(inject("pages"))
  .filter((f) => f.endsWith(".txt"))
  .map((f) => f.slice(0, -4));
const longest = "sc15-0x132-fccd8e2eafb9";

/** A window tall enough for the rows of a small run. */
const tall = { viewport: { width: 1280, height: 3000 } };
const terminal = (name: string) =>
  readFileSync(`${inject("pages")}/${name}.txt`, "utf8")
    .split("\n")
    .flatMap((l) => {
      const [, at, lane, says] = /^ *(\d+\.\d{6}) (?:[^ ] )+ (\S+) +(.*)$/.exec(l) ?? [];
      return at ? [`${at}  ${lane}  ${says}`] : [];
    });
const lit = (page: Page) => page.locator(".row:not(.dim) .what").allTextContents();
const words = async (page: Page, side = 0) => (await entries(page, side)).map((e) => e.split("  ")[2] ?? "");
const overflow = (page: Page) => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
const pressed = (page: Page) =>
  page
    .locator('.bar [aria-pressed="true"]')
    .filter({ visible: true })
    .evaluateAll((all) => all.map((b) => b.textContent?.replace(/\d+$/, "")));

describe.each(browsers)("in %s", (kind) => {
  // Pages of one Firefox take the keyboard from each other.
  const check = kind === "firefox" ? test : test.concurrent;

  check.for(kept)("%s says what a terminal says", async (name, context) => {
    const page = await open(context, kind, name);
    if (await page.locator("#violation").count()) context.expect((await chosen(page)).is).toBe("Violation");
    await page.keyboard.press("r");
    await context.expect.poll(() => pressed(page)).toContain("Routine");
    await page.evaluate(() => dispatchEvent(new Event("beforeprint")));
    context.expect(await entries(page)).toEqual(terminal(name));
    context.expect(await overflow(page)).toBe(0);
  });

  check("a page loads nothing and runs nothing else, whatever gets into it", async (context) => {
    const page = await open(context, kind, "ack-on-timeout", { ...desk, silent: false });
    const refused = await page.evaluate(async () => {
      const out: string[] = [];
      document.addEventListener("securitypolicyviolation", (e) => out.push(e.effectiveDirective));
      const script = Object.assign(document.createElement("script"), { textContent: "document.title = 'taken'" });
      const image = Object.assign(document.createElement("img"), { src: "https://example.com/a.png" });
      document.body.append(script, image);
      await fetch("https://example.com/").catch(() => {});
      await new Promise((r) => setTimeout(r, 100));
      script.remove();
      image.remove();
      return out.sort();
    });
    context.expect(refused).toEqual(["connect-src", "img-src", "script-src-elem"]);
    context.expect(await page.title()).toBe("SC-03 ambiguous-commit seed 0x2");
  });

  check("the keyboard goes along what led to a violation and back", async (context) => {
    const page = await open(context, kind, "ack-on-timeout");
    const { poll } = context.expect;
    const violation = { is: "Violation", says: "INV-01 producer-0 seq 0 was acked by agent-a and is not in the log", at: "#violation" };
    const ack = { is: "Ack", says: "batch 0 is committed: orders/0 offsets 0..0, says agent-a", at: "#97" };
    const fault = { is: "Fault", says: "error_before hits agent-a's put orders.g0 record 2", at: "#85" };
    context.expect(await chosen(page)).toEqual(violation);
    const chain = await lit(page);
    context.expect(chain).toHaveLength(6);
    for (const [key, then] of [
      ["ArrowLeft", ack],
      ["ArrowLeft", fault],
      ["ArrowRight", ack],
      ["ArrowDown", violation],
      ["ArrowUp", ack],
      ["v", violation],
    ] as const) {
      await page.keyboard.press(key);
      await poll(() => chosen(page)).toEqual(then);
    }
    await page.keyboard.press("c");
    await poll(() => words(page)).toEqual(chain);
    await page.keyboard.press("c");
    await poll(() => entries(page)).toHaveLength(10);
    // What has the focus says which entry it is.
    await page.locator(".list").focus();
    context.expect(await page.evaluate(() => document.getElementById(document.activeElement?.getAttribute("aria-activedescendant") ?? "")?.textContent)).toContain("INV-01");
  });

  check("a search, and what it takes to leave it", async (context) => {
    const page = await open(context, kind, "ack-on-timeout");
    const { poll } = context.expect;
    const found = page.locator("output");
    await page.keyboard.press("/");
    await page.keyboard.type("ok genesis");
    // The chosen entry stays, whatever is looked for.
    await poll(() => found.textContent()).toBe("3 found");
    context
      .expect((await words(page)).filter((w) => !w.startsWith("INV-01")))
      .toEqual(["agent-a put orders.g0 record 1: ok, genesis at epoch 1", "agent-a put orders.g1 record 1: ok, genesis at epoch 1"]);
    // Letters are part of a word there, not keys.
    await page.keyboard.type(" vtc");
    await poll(() => found.textContent()).toBe("1 found");
    // Enter keeps what was found, Escape does not.
    await page.keyboard.press("Enter");
    await poll(() => page.evaluate(() => document.activeElement?.className)).toBe("list");
    context.expect(await found.textContent()).toBe("1 found");
    await page.keyboard.press("/");
    await page.keyboard.press("Escape");
    await poll(() => entries(page)).toHaveLength(10);
    context.expect([await page.locator("input").inputValue(), await found.textContent()]).toEqual(["", ""]);
    await page.keyboard.press("ArrowUp");
    await poll(async () => (await chosen(page)).is).toBe("Ack");
  });

  check("the help says which keys there are", async (context) => {
    const page = await open(context, kind, "ack-on-timeout");
    const { poll } = context.expect;
    const help = page.locator("dialog");
    await page.keyboard.press("?");
    await poll(() => help.isVisible()).toBe(true);
    await page.keyboard.press("ArrowUp");
    await page.keyboard.press("Escape");
    await poll(() => help.isVisible()).toBe(false);
    context.expect((await chosen(page)).is).toBe("Violation");
  });

  check("classes and lanes can be switched off", async (context) => {
    const page = await open(context, kind, "ack-on-timeout");
    const { poll } = context.expect;
    const lanes = async () => new Set((await entries(page)).map((e) => e.split("  ")[1]));
    const [commits, store, agent] = [page.locator(".bar").getByText("Commit"), page.locator(".names").getByText("store"), page.locator(".names").getByText("agent-a")];
    const all = new Set(["store", "agent-a", "world", "net", "producer-0", "check"]);
    context.expect(await pressed(page)).toEqual(["Commit", "Write", "Ack", "Fault", "Node", "Even"]);
    await commits.click();
    await poll(() => entries(page)).toHaveLength(8);
    await commits.click();
    await poll(() => entries(page)).toHaveLength(10);
    await store.click();
    await poll(lanes).toEqual(new Set([...all].filter((l) => l !== "store")));
    await store.click();
    await poll(lanes).toEqual(all);
    await agent.click({ modifiers: ["Shift"] });
    await poll(lanes).toEqual(new Set(["agent-a", "check"]));
    await agent.click({ modifiers: ["Shift"] });
    await poll(lanes).toEqual(all);
  });

  check("a pointer finds the marks", async (context) => {
    const page = await open(context, kind, "ack-on-timeout");
    const { poll } = context.expect;
    const ring = async () => {
      const box = await page.locator(".ring.chosen").boundingBox();
      return box && { x: box.x + box.width / 2, y: box.y + box.height / 2 };
    };
    // Every entry has its mark where the ring goes when the keyboard chooses it.
    const marks: [says: string | undefined, x: number, y: number][] = [];
    for (let i = 0, last: Awaited<ReturnType<typeof ring>> = null; i < 10; i++) {
      if (i) await page.keyboard.press("ArrowUp");
      await poll(ring).not.toEqual(last);
      last = await ring();
      marks.push([(await chosen(page)).says ?? undefined, last?.x ?? 0, last?.y ?? 0]);
    }
    for (const [says, x, y] of marks) {
      await page.mouse.move(x + 3, y + 2);
      await poll(() => page.locator(".tip p").textContent()).toBe(says);
      await page.mouse.click(x + 3, y + 2);
      await poll(async () => (await chosen(page)).says).toBe(says);
    }
    await page.mouse.move(5, 5);
    await poll(() => page.locator(".tip").isVisible()).toBe(false);
    await page.locator(".row", { hasText: "opens orders.g1" }).click();
    await poll(async () => (await chosen(page)).says).toBe("opens orders.g1: serving at record 1, epoch 1");
  });

  check("a wheel comes closer to what is under it", async (context) => {
    const page = await open(context, kind, longest);
    const { poll } = context.expect;
    const long = () => page.locator(".plane").evaluate((e) => e.clientWidth);
    /** The time at a place, by the ruler. */
    const under = (x: number) =>
      page.locator(".axis text").evaluateAll((all, x) => {
        const at = all.map((t) => {
          const { x, width } = t.getBoundingClientRect();
          return { x: x + width / 2, says: Number(t.textContent) };
        });
        const [a, b] = [at[0], at.at(-1)];
        return a && b ? a.says + ((x - a.x) / (b.x - a.x)) * (b.says - a.says) : Number.NaN;
      }, x);
    await page.keyboard.press("t");
    await page.keyboard.press("0");
    await poll(long).toBeLessThan(desk.viewport.width);
    const { x = 0, y = 0 } = (await page.locator(".plane").boundingBox()) ?? {};
    const before = await under(x + 500);
    await page.mouse.move(x + 500, y + 40);
    await page.keyboard.down("Control");
    for (let i = 0; i < 4; i++) await page.mouse.wheel(0, -120);
    await page.keyboard.up("Control");
    await poll(long).toBeGreaterThan(50_000);
    context.expect(Math.abs((await under(x + 500)) - before)).toBeLessThan(0.05);
    await page.keyboard.press("0");
    await poll(long).toBeLessThan(desk.viewport.width);
  });

  check("the address leads back to an entry", async (context) => {
    const page = await open(context, kind, "ack-on-timeout#97");
    context.expect((await chosen(page)).is).toBe("Ack");
    await page.evaluate(() => {
      location.hash = "violation";
    });
    await context.expect.poll(async () => (await chosen(page)).is).toBe("Violation");
    const both = await open(context, kind, "ack-on-timeout.both#b97");
    context.expect(await both.locator(".detail .quiet").first().textContent()).toContain("without it");
  });

  check("the longest run opens and goes on at once", async (context) => {
    const page = await open(context, kind, longest);
    await page.keyboard.press("r");
    await context.expect.poll(() => pressed(page)).toContain("Routine");
    context.expect(await page.locator(".row").count()).toBeLessThan(80);
    const slowest = await page.evaluate(async () => {
      let most = 0;
      for (const key of ["ArrowUp", "ArrowLeft", "0", "ArrowUp", "t", "ArrowUp", "+", "c", "c", "r", "ArrowUp"]) {
        const start = performance.now();
        document.dispatchEvent(new KeyboardEvent("keydown", { key }));
        document.body.getBoundingClientRect();
        most = Math.max(most, performance.now() - start);
        await new Promise((r) => requestAnimationFrame(r));
      }
      return most;
    });
    context.expect(slowest).toBeLessThan(1000);
    // Whatever is chosen is in sight, in the list and on the timeline.
    const { y = 0, height = 0 } = (await page.locator('.row[aria-selected="true"]').boundingBox()) ?? {};
    context.expect(y).toBeGreaterThan((await page.locator(".top").boundingBox())?.height ?? 0);
    context.expect(y + height).toBeLessThanOrEqual(desk.viewport.height);
    const x = (await page.locator(".ring.chosen").boundingBox())?.x ?? -1;
    context.expect(x).toBeGreaterThan(0);
    context.expect(x).toBeLessThan(desk.viewport.width);
  });

  check("two runs stand side by side, and part where they part", async (context) => {
    const page = await open(context, kind, "ack-on-timeout.both", tall);
    const { poll } = context.expect;
    context.expect(await page.locator(".heads > *").allTextContents()).toEqual(["with the bug", "without it"]);
    const [bug, sound] = [await entries(page, 0), await entries(page, 1)];
    context.expect(bug).toEqual((await entries(await open(context, kind, "ack-on-timeout", tall))).filter((e) => bug.includes(e)));
    context.expect(sound.at(-1)).toContain("batch 1 is committed");
    context.expect(sound.join()).not.toContain("INV-01");
    await page.locator(".fold").click();
    await poll(() => page.locator(".fold").count()).toBe(0);
    context.expect(await entries(page, 0)).toHaveLength(10);
    // The first row that only one of them has.
    await page.keyboard.press("p");
    await poll(async () => (await chosen(page)).says).toMatch(/^agent-a put segment/);
    context.expect(await page.locator(".detail").textContent()).toContain("With the bug: nothing like it");
    await page.keyboard.press("n");
    await poll(async () => (await chosen(page)).is).toBe("Violation");
    await page.keyboard.press("c");
    await poll(() => entries(page, 0)).toHaveLength(6);
  });

  check("a phone has room for both runs, one after the other", async (context) => {
    for (const name of ["ack-on-timeout", "ack-on-timeout.both", "gc-skips-slot-check.both"]) {
      const page = await open(context, kind, name, phone);
      context.expect([name, await overflow(page)]).toEqual([name, 0]);
      const last = page.locator(".row .entry").filter({ visible: true }).last();
      const says = await last.locator(".what").textContent();
      await last.tap();
      await context.expect.poll(async () => (await chosen(page)).says).toBe(says);
      const at = await page.locator('.row[aria-selected="true"]').boundingBox();
      const sheet = await page.locator(".detail").boundingBox();
      context.expect((at?.y ?? 0) + (at?.height ?? 0)).toBeLessThanOrEqual(sheet?.y ?? 0);
      const small = await page
        .locator(".bar :is(button, input)")
        .filter({ visible: true })
        .evaluateAll((all) => all.filter((b) => b.getBoundingClientRect().height < 44).length);
      context.expect(small).toBe(0);
    }
  });

  check("paper gets every entry", async (context) => {
    const page = await open(context, kind, "ack-on-timeout", { viewport: { width: 1280, height: 400 } });
    await page.keyboard.press("r");
    await context.expect.poll(() => pressed(page)).toContain("Routine");
    const all = terminal("ack-on-timeout").length;
    context.expect(await page.locator(".row").count()).toBeLessThan(all / 2);
    await page.evaluate(() => dispatchEvent(new Event("beforeprint")));
    context.expect(await page.locator(".row").count()).toBe(all);
    await page.evaluate(() => dispatchEvent(new Event("afterprint")));
    context.expect(await page.locator(".row").count()).toBeLessThan(all / 2);
  });

  check.for(["ack-on-timeout", "ack-on-timeout.both"])("everybody can read %s", async (name, context) => {
    for (const how of [desk, phone]) {
      const page = await open(context, kind, name, { ...how, reducedMotion: "reduce" });
      await page.evaluate(axe);
      const found = (await page.evaluate("axe.run(document, { resultTypes: ['violations'] })")) as AxeResults;
      context.expect(found.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(", ")}`)).toEqual([]);
    }
  });
});

test("there is a page for each bundle that is kept", ({ expect }) => {
  expect(kept.length).toBeGreaterThan(35);
  for (const name of kept) expect(existsSync(`${inject("pages")}/${name}.html`)).toBe(true);
});
