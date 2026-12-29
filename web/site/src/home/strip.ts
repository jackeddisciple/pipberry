/**
 * The numbers go by without end, and the berry walks on the line over them. They stop for whoever points at them or
 * reaches them by keyboard, can be pulled along, and have a button that holds them. Whoever asks for less motion has
 * them side by side.
 */
import { inView } from "motion";
import { stride } from "./walk.ts";

/** How many px go by in a second, and in how many seconds the numbers come to that, or to rest. */
const SPEED = 46;
const CATCH = 0.28;
/** Who pulls further than so many px does not mean the link below. */
const PULL = 5;

const strip = document.querySelector<HTMLElement>("[data-strip]");
const track = strip?.querySelector<HTMLElement>(".track");
const walker = strip?.querySelector<HTMLElement>(".walker");
if (strip && track && walker && !matchMedia("(prefers-reduced-motion: reduce)").matches) run(strip, track, walker);

function run(strip: HTMLElement, track: HTMLElement, walker: HTMLElement) {
  const berry = walker.querySelector<SVGElement>("svg");
  const round = () => (track.firstElementChild as HTMLElement).offsetWidth;
  const stops = new Set<"pointer" | "focus" | "button">();
  let way = 0;
  let pace = SPEED;
  let goal: number | undefined;
  let hand: { id: number; from: number; x: number; at: number } | undefined;
  let last = 0;
  let next = 0;

  const show = () => {
    const all = round();
    track.style.transform = `translateX(${-(((way % all) + all) % all)}px)`;
    const { lean, rise, leaf } = stride(way / walker.offsetHeight, pace / SPEED);
    walker.style.transform = `translateY(${-rise * 100}%) rotate(${lean}deg)`;
    berry?.style.setProperty("--leaf", `${leaf}deg`);
  };
  const go = (now: number) => {
    const s = Math.min(0.05, (now - last) / 1000);
    last = now;
    if (hand) pace *= Math.exp(-s / CATCH);
    else {
      const wanted = goal === undefined ? (stops.size ? 0 : SPEED) : (goal - way) / CATCH;
      pace += (wanted - pace) * (1 - Math.exp(-s / CATCH));
      way += pace * s;
    }
    show();
    next = requestAnimationFrame(go);
  };
  inView(strip, () => {
    last = performance.now();
    next = requestAnimationFrame(go);
    return () => cancelAnimationFrame(next);
  });

  strip.addEventListener("pointerenter", (e) => e.pointerType !== "touch" && stops.add("pointer"));
  strip.addEventListener("pointerleave", () => stops.delete("pointer"));

  const hold = strip.parentElement?.querySelector<HTMLButtonElement>(".hold");
  hold?.addEventListener("click", () => {
    if (!stops.delete("button")) stops.add("button");
    hold.setAttribute("aria-pressed", `${stops.has("button")}`);
  });

  // Whoever comes by keyboard gets the number in the middle, the shortest way round.
  strip.addEventListener("focusin", (e) => {
    const link = e.target as HTMLElement;
    if (!link.matches(":focus-visible")) return;
    stops.add("focus");
    const [box, at] = [strip.getBoundingClientRect(), link.getBoundingClientRect()];
    goal = way + (at.left + at.right - box.left - box.right) / 2;
  });
  strip.addEventListener("focusout", () => {
    stops.delete("focus");
    goal = undefined;
  });

  let pulled = 0;
  strip.addEventListener("pointerdown", (e) => {
    pulled = 0;
    if (e.isPrimary && e.button === 0) hand = { id: e.pointerId, from: e.clientX, x: e.clientX, at: e.timeStamp };
  });
  strip.addEventListener("pointermove", (e) => {
    if (e.pointerId !== hand?.id) return;
    const by = hand.x - e.clientX;
    const s = Math.max(1, e.timeStamp - hand.at) / 1000;
    pulled = Math.max(pulled, Math.abs(e.clientX - hand.from));
    if (pulled > PULL) strip.setPointerCapture(e.pointerId);
    way += by;
    pace += (by / s - pace) * 0.4;
    Object.assign(hand, { x: e.clientX, at: e.timeStamp });
  });
  for (const over of ["pointerup", "pointercancel"] as const) {
    strip.addEventListener(over, (e) => {
      if (e.pointerId === hand?.id) hand = undefined;
    });
  }
  strip.addEventListener("click", (e) => pulled > PULL && e.preventDefault(), { capture: true });
  strip.addEventListener("dragstart", (e) => e.preventDefault());
}
