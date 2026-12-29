import { mkdir, readFile, writeFile } from "node:fs/promises";
import type { BrowserContextOptions, Page } from "playwright-core";
import { test } from "vitest";
import { desk, open, phone } from "./open.ts";

const at = (path: string) => new URL(path, import.meta.url);

/**
 * Ahem, the public domain font of the web platform tests: every letter is a box,
 * and half as wide as the font is high, which no system has to round.
 */
const boxes = (await readFile(at("Ahem.ttf"))).toString("base64");
const style = `
  *, ::before, ::placeholder { font-family: boxes !important; font-weight: 400 !important; letter-spacing: 0 !important; transition: none !important }
  #violation::before { content: "x " !important }`;

/** Has a page use the boxes from the start, as it measures its texts when it opens. */
const inBoxes = (page: Page) =>
  page.addInitScript(
    ([font, css]) => {
      const bytes = Uint8Array.from(atob(font), (c) => c.charCodeAt(0));
      document.fonts.add(new FontFace("boxes", bytes, { sizeAdjust: "50%", ascentOverride: "150%", descentOverride: "40%", lineGapOverride: "0%" } as FontFaceDescriptors));
      new MutationObserver((_, once) => {
        if (!document.head) return;
        once.disconnect();
        document.head.append(Object.assign(document.createElement("style"), { textContent: css }));
      }).observe(document, { childList: true, subtree: true });
    },
    [boxes, style] as const,
  );

/** Pages as they are meant to look, after some keys. To take new ones, delete the old, run this again and look at them. */
const pictures: Record<string, [page: string, how: BrowserContextOptions, keys: string[]]> = {
  one: ["gc-skips-slot-check", desk, []],
  routine: ["ack-on-timeout", desk, ["r", "ArrowLeft", "ArrowLeft"]],
  time: ["ack-on-timeout", desk, ["r", "t", "+", "+", "ArrowLeft"]],
  chain: ["reuses-offsets", desk, ["c"]],
  both: ["ack-on-timeout.both", { viewport: { width: 1440, height: 1100 } }, []],
  phone: ["ack-on-timeout", phone, []],
  "phone-both": ["gc-skips-slot-check.both", phone, ["ArrowDown", "ArrowDown", "ArrowDown"]],
};

/**
 * How many pixels of one picture have a colour that is nowhere within a pixel of
 * the same place in the other. Systems draw the edge of a letter differently.
 */
const differ = (page: Page, a: Buffer, b: Buffer) =>
  page.evaluate(
    async (pictures) => {
      const [x, y] = await Promise.all(
        pictures.map(async (png) => {
          const bitmap = await createImageBitmap(new Blob([Uint8Array.from(atob(png), (c) => c.charCodeAt(0))]));
          const canvas = new OffscreenCanvas(bitmap.width, bitmap.height).getContext("2d") as OffscreenCanvasRenderingContext2D;
          canvas.drawImage(bitmap, 0, 0);
          return canvas.getImageData(0, 0, bitmap.width, bitmap.height);
        }),
      );
      if (!x || !y || x.width !== y.width || x.height !== y.height) return Number.POSITIVE_INFINITY;
      const { width, height } = x;
      const strange = (p: Uint8ClampedArray, q: Uint8ClampedArray, at: number) => {
        for (let c = at; c < at + 3; c++) {
          let [least, most] = [255, 0];
          for (let dy = -4 * width; dy <= 4 * width; dy += 4 * width)
            for (let dx = -4; dx <= 4; dx += 4) [least, most] = [Math.min(least, q[c + dy + dx] ?? 255), Math.max(most, q[c + dy + dx] ?? 0)];
          if ((p[c] ?? 0) < least - 60 || (p[c] ?? 0) > most + 60) return true;
        }
        return false;
      };
      let n = 0;
      for (let at = 0; at < 4 * width * height; at += 4) if (strange(x.data, y.data, at) || strange(y.data, x.data, at)) n++;
      return n;
    },
    [a.toString("base64"), b.toString("base64")],
  );

test.concurrent.for(Object.entries(pictures))("%s looks as it did", async ([name, [file, how, keys]], context) => {
  const page = await open(context, "chromium", file, { ...how, bypassCSP: true, reducedMotion: "reduce", first: inBoxes });
  for (const key of keys) await page.keyboard.press(key);
  await page.evaluate(async () => {
    // Two frames, for what a new width of the letters moves.
    for (let i = 0; i < 2; i++) await new Promise((r) => requestAnimationFrame(r));
    // The few characters the font has no box for.
    const texts = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    for (let t = texts.nextNode(); t; t = texts.nextNode()) if (t.parentElement?.checkVisibility()) t.nodeValue = (t.nodeValue ?? "").replace(/[↑↓']/g, "x");
  });
  const now = await page.screenshot();
  const golden = await readFile(at(`pictures/${name}.png`)).catch(() => undefined);
  const off = golden && (await differ(page, golden, now));
  if (off === undefined || off > 0) {
    const folder = golden ? "failed" : "pictures";
    await mkdir(at(folder), { recursive: true });
    await writeFile(at(`${folder}/${name}.png`), now);
  }
  context.expect(golden, `there was no picture of ${name}, look at the new one`).toBeDefined();
  context.expect(off, `pixels that differ, see browser/failed/${name}.png`).toBeLessThan(25);
});
