/**
 * The berry of the logo leaves the bar, goes over the heading and stays in the bucket: once when the page opens, and
 * again for whoever points at the heading. The letters that move are doubles. The heading itself stays as it is, for
 * those who have it read to them, search it or copy it.
 */
import { berry, drops, letter, type Spot, trip } from "./hops.ts";

const heading = document.querySelector<HTMLElement>("[data-hops]");
const pip = heading?.querySelector<HTMLElement>(".pip");
const brand = document.querySelector<HTMLElement>(".brand");
const reduced = matchMedia("(prefers-reduced-motion: reduce)");

/** After this many ms the page has settled, and somebody looks at it. */
const CALM = 450;
/** So many seconds after the dive the logo in the bar has its berry back. */
const BACK = 0.35;

let stop: (() => void) | undefined;

let over = () => {};
/** Whether the way that the page opens with is over, or nobody was there to see it. Nothing else begins before. */
export const opened = new Promise<void>((yes) => {
  over = yes;
});

if (heading && pip) {
  const play = (from: Element) => {
    if (!stop && !reduced.matches) stop = perform(heading, pip, from);
  };
  const open = () => {
    const { top, bottom } = heading.getBoundingClientRect();
    if (top > 0 && bottom < innerHeight) play(brand?.querySelector("svg") ?? pip);
    if (!stop) over();
    heading.classList.add("begun");
  };
  const again = () => heading.classList.contains("begun") && play(pip);
  Promise.all([document.fonts.ready, looked()]).then(() => setTimeout(open, CALM));
  heading.addEventListener("pointerenter", (e) => e.pointerType !== "touch" && again());
  heading.addEventListener("click", (e) => (e as PointerEvent).pointerType === "touch" && again());
  new IntersectionObserver(([seen]) => !seen?.isIntersecting && stop?.()).observe(heading);
  reduced.addEventListener("change", () => stop?.());
} else over();

/** Many a page is opened behind another one first. */
function looked() {
  return new Promise<void>((go) => {
    if (!document.hidden) return go();
    document.addEventListener("visibilitychange", () => go(), { once: true });
  });
}

function perform(heading: HTMLElement, pip: HTMLElement, from: Element) {
  const { em, letters, words, home, start } = survey(heading, pip, from);
  const way = trip(start, words, home);
  const dive = way.legs.at(-1);
  const back = dive ? dive.start + dive.lasts + BACK : 0;
  const left = from === pip ? undefined : brand;

  const cast = document.createElement("span");
  cast.className = "cast";
  cast.setAttribute("aria-hidden", "true");
  cast.append(...letters.map((l) => l.el));
  const splash: HTMLElement[] = [];

  const flyer = pip.cloneNode(true) as HTMLElement;
  flyer.classList.add("flies");
  const rest = pip.getBoundingClientRect();
  flyer.style.cssText = `font-size: ${rest.width}px; left: ${rest.left + scrollX}px; top: ${rest.top + scrollY}px`;
  const both = [pip, flyer].map((el) => ({ el, logo: el.querySelector("svg") }));

  const show = (t: number) => {
    const b = berry(way, t);
    for (const { el, logo } of both) {
      el.style.transform = `translate(${(b.x - home.x) * em}px, ${(b.y - home.y) * em}px) scale(${b.size * b.wide}, ${b.size * b.high})`;
      el.style.setProperty("--leaf", `${b.leaf}deg`);
      if (logo) logo.style.transform = `rotate(${b.turn}deg)`;
    }
    const dives = t >= way.dives;
    heading.classList.toggle("dives", dives);
    flyer.hidden = dives;
    left?.toggleAttribute("data-away", t < back);
    for (const { el, spot, high } of letters) {
      const { press, lift, lean } = letter(way, spot, t);
      const by = press / high;
      el.style.transform = press || lift || lean ? `translateY(${-lift}em) rotate(${lean}deg) scale(${1 + 0.6 * by}, ${1 - by})` : "";
      el.style.setProperty("--lit", `${Math.round(Math.min(1, lift * 9) * 100)}%`);
    }
    const thrown = drops(way, t);
    while (splash.length < thrown.length) splash.push(cast.appendChild(document.createElement("i")));
    for (const [n, el] of splash.entries()) {
      const d = thrown.find((one) => one.n === n);
      el.style.transform = d ? `translate(${d.x}em, ${d.y}em) scale(${d.size})` : "scale(0)";
    }
  };

  let next = 0;
  let began = 0;
  const go = (now: number) => {
    began ||= now;
    const t = (now - began) / 1000;
    if (t >= way.ends) return end();
    show(t);
    next = requestAnimationFrame(go);
  };
  const end = () => {
    cancelAnimationFrame(next);
    size.disconnect();
    cast.remove();
    flyer.remove();
    heading.classList.remove("playing", "dives");
    left?.removeAttribute("data-away");
    pip.removeAttribute("style");
    pip.querySelector("svg")?.removeAttribute("style");
    stop = undefined;
    over();
  };
  const { offsetWidth } = heading;
  const size = new ResizeObserver(() => heading.offsetWidth !== offsetWidth && end());

  show(0);
  heading.append(cast);
  document.body.append(flyer);
  heading.classList.add("playing");
  size.observe(heading);
  next = requestAnimationFrame(go);
  return end;
}

/** The middle and the bottom of the round part of a berry, and how wide it is. */
function body(of: Element) {
  const round = [...of.querySelectorAll("circle")].map((c) => c.getBoundingClientRect());
  const [left, right] = [Math.min(...round.map((r) => r.left)), Math.max(...round.map((r) => r.right))];
  return { x: (left + right) / 2, y: Math.max(...round.map((r) => r.bottom)), width: right - left };
}

interface Double {
  el: HTMLElement;
  /** The middle of its top. */
  spot: Spot;
  /** How high it is over the line it stands on. */
  high: number;
}

/** Finds every letter where the page has put it, and where on each word before the bucket the berry can sit. */
function survey(heading: HTMLElement, pip: HTMLElement, from: Element) {
  const { left, top } = heading.getBoundingClientRect();
  const { fontSize, fontWeight, fontFamily } = getComputedStyle(heading);
  const em = Number.parseFloat(fontSize);
  const pen = document.createElement("canvas").getContext("2d");
  if (!pen) throw new Error("there is nothing to measure letters with");
  pen.font = `${fontWeight} 100px ${fontFamily}`;

  const letters: Double[] = [];
  const words: Double[][] = [[]];
  const lines: number[] = [];
  const range = document.createRange();
  const nodes = document.createTreeWalker(heading, NodeFilter.SHOW_TEXT);
  while (nodes.nextNode()) {
    const node = nodes.currentNode as Text;
    for (const [i, sign] of [...node.data].entries()) {
      if (!sign.trim()) {
        if (words.at(-1)?.length) words.push([]);
        continue;
      }
      range.setStart(node, i);
      range.setEnd(node, i + 1);
      const at = range.getBoundingClientRect();
      if (!lines.includes(at.top)) lines.push(at.top);
      const line = lines.indexOf(at.top);
      const [x, y] = [(at.left - left) / em, (at.top - top) / em];
      const ink = pen.measureText(sign);
      const high = ink.actualBoundingBoxAscent / 100;
      const middle = (ink.actualBoundingBoxRight - ink.actualBoundingBoxLeft) / 200;
      const ground = ink.fontBoundingBoxAscent / 100;
      const el = document.createElement("span");
      el.textContent = sign;
      el.classList.toggle("pink", node.parentElement?.closest(".pink") !== null);
      el.style.cssText = `left: ${at.left - left}px; top: ${at.top - top}px; transform-origin: ${middle}em ${ground}em`;
      const one = { el, high, spot: { x: x + middle, y: y + ground - high, line } };
      letters.push(one);
      words.at(-1)?.push(one);
    }
  }

  const place = (of: Element) => {
    const { x, y, width } = body(of);
    return { x: (x - left) / em, y: (y - top) / em, line: 0, width, room: of.getBoundingClientRect().top / em };
  };
  const [home, there] = [place(pip), place(from)];
  const far = ({ spot }: Double) => Math.hypot(spot.x - home.x, spot.y - home.y);
  const under = letters.reduce((a, b) => (far(b) < far(a) ? b : a));
  const bucket = words.findIndex((word) => word.includes(under));
  home.line = there.line = under.spot.line;
  return {
    em,
    letters,
    words: words.slice(0, bucket).map(seat),
    home,
    start: { ...there, size: there.width / home.width },
  };
}

/** The low letter closest to the middle of a word. */
function seat(word: Double[]): Spot {
  const xs = word.map((l) => l.spot.x);
  const middle = (Math.min(...xs) + Math.max(...xs)) / 2;
  const lowest = Math.min(...word.map((l) => l.high));
  const low = word.filter((l) => l.high < lowest + 0.05);
  return low.reduce((a, b) => (Math.abs(b.spot.x - middle) < Math.abs(a.spot.x - middle) ? b : a)).spot;
}
