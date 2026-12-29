/**
 * What is marked with data-live rests as a finished picture. It tells how it came about once, when somebody scrolls to
 * it, and again for whoever points at it, reaches it by keyboard or taps it.
 */
import { animate, inView } from "motion";
import { ease } from "../islands/ease.ts";
import { opened } from "./pip.ts";

/** For how many ms what goes round and round does so for who only scrolls by, unless data-live says so itself. */
const TURN = 5000;
/** How much of it or of the window has to be seen for how many ms, and how many ms after another one it begins. */
const SEEN = 0.6;
const GLANCE = 150;
const APART = 450;

const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
/** When the last one began that had its turn. */
let last = -APART;

if (!still) for (const el of document.querySelectorAll<HTMLElement>("[data-live]")) enliven(el);

type Look = "pointer" | "focus" | "turn";

function enliven(el: HTMLElement) {
  const film = el.querySelector("video");
  if (film) project(el, film);
  const looks = new Set<Look>();
  let had = false;
  let ending: Animation[] = [];

  const look = (how: Look, now: boolean) => {
    if (now === looks.has(how)) return;
    if (now) {
      looks.add(how);
      begin();
    } else {
      looks.delete(how);
      if (!looks.size) rest();
    }
  };
  const begin = async () => {
    had = true;
    await awake(el);
    if (!looks.size) return;
    for (const a of ending) a.effect?.updateTiming({ iterations: Infinity });
    ending = [];
    el.setAttribute("data-on", "");
    el.dispatchEvent(new CustomEvent("live", { detail: true }));
    tell(el);
  };
  // What goes round and round comes to the end of its round first.
  const rest = async () => {
    el.dispatchEvent(new CustomEvent("live", { detail: false }));
    const rounds = parts(el, true);
    ending = rounds;
    for (const a of rounds) a.effect?.updateTiming({ iterations: (a.effect.getComputedTiming().currentIteration ?? 0) + 1 });
    await Promise.allSettled(rounds.map((a) => a.finished));
    if (looks.size || ending !== rounds) return;
    el.removeAttribute("data-on");
    ending = [];
    for (const a of rounds) {
      a.effect?.updateTiming({ iterations: Infinity });
      a.currentTime = 0;
    }
  };

  el.addEventListener("pointerenter", (e) => e.pointerType !== "touch" && look("pointer", true));
  el.addEventListener("pointerleave", () => look("pointer", false));
  el.addEventListener("focusin", (e) => (e.target as Element).matches(":focus-visible") && look("focus", true));
  el.addEventListener("focusout", (e) => !el.contains(e.relatedTarget as Node | null) && look("focus", false));

  let timer: ReturnType<typeof setTimeout>;
  const turn = () => {
    clearTimeout(timer);
    look("turn", false);
    look("turn", true);
    timer = setTimeout(() => look("turn", false), Number(el.dataset.live) || TURN);
  };
  el.addEventListener("click", (e) => (e as PointerEvent).pointerType === "touch" && turn());
  opened.then(() =>
    inView(
      el,
      () => {
        const not = soon(() => had || turn());
        return () => {
          not();
          look("turn", false);
        };
      },
      { amount: Math.min(SEEN, (SEEN * innerHeight) / el.offsetHeight) },
    ),
  );
}

/** Does something in a moment, and not together with what others do. Returns how to call it off. */
function soon(go: () => void) {
  const ask = () => {
    const wait = last + APART - performance.now();
    if (wait > 0) {
      timer = setTimeout(ask, wait);
      return;
    }
    last = performance.now();
    go();
  };
  let timer = setTimeout(ask, GLANCE);
  return () => clearTimeout(timer);
}

/** An island that is still asleep hears nothing, and must not find its parts changed when it wakes up. */
async function awake(el: HTMLElement) {
  const island = el.closest("astro-island[ssr]");
  if (island) await new Promise((yes) => island.addEventListener("astro:hydrate", yes, { once: true }));
}

/** What moves in there, either what goes round and round or what has an end. */
function parts(el: HTMLElement, endless: boolean) {
  return el.getAnimations({ subtree: true }).filter((a) => (a.effect?.getTiming().iterations === Infinity) === endless);
}

/** Plays what is told to its end, which is the finished picture. */
async function tell(el: HTMLElement) {
  if (el.hasAttribute("data-told")) return;
  count(el);
  el.setAttribute("data-told", "");
  await Promise.allSettled(parts(el, false).map((a) => a.finished));
  el.removeAttribute("data-told");
}

function count(el: HTMLElement) {
  for (const n of el.querySelectorAll<HTMLElement>("[data-count]")) {
    const to = Number(n.dataset.count);
    animate(0, to, { duration: 1.2, ease, onUpdate: (x) => (n.textContent = Math.round(x).toLocaleString("en-US")) });
  }
}

/** A film begins and ends with the same picture, so it can run to its end when nobody looks any more. */
function project(el: HTMLElement, film: HTMLVideoElement) {
  const cues = [...el.querySelectorAll<HTMLElement>("[data-at]")];
  const tracks = [...el.querySelectorAll<HTMLElement>("[data-track]")].map((n) => ({ n, track: JSON.parse(n.dataset.track ?? "[]") as [number, number][] }));
  const show = (time: number) => {
    for (const cue of cues) cue.toggleAttribute("data-wait", time < Number(cue.dataset.at));
    for (const { n, track } of tracks) n.textContent = Math.round(between(track, time)).toLocaleString("en-US");
  };
  const follow = () => {
    show(film.ended ? Infinity : film.currentTime);
    if (!film.ended && !film.paused) requestAnimationFrame(follow);
  };
  film.addEventListener("playing", follow);
  inView(
    film,
    () => {
      film.preload = "auto";
    },
    { margin: "400px" },
  );
  el.addEventListener("live", (e) => {
    if (!(e as CustomEvent<boolean>).detail || !film.paused) return;
    // If it does not load, or the browser does not want it, the picture stays.
    film.play().catch(() => {});
  });
}

/** The value at a time, of a list of times and values. */
function between(track: [number, number][], time: number) {
  const next = track.findIndex(([at]) => at > time);
  const [to, from] = [track[next], track[next - 1]];
  if (!to) return track.at(-1)?.[1] ?? 0;
  if (!from) return to[1];
  return from[1] + ((to[1] - from[1]) * (time - from[0])) / (to[0] - from[0]);
}

for (const cards of document.querySelectorAll<HTMLElement>("[data-spot]")) {
  cards.addEventListener("pointermove", (e) => {
    for (const card of cards.querySelectorAll<HTMLElement>(".card")) {
      const { left, top } = card.getBoundingClientRect();
      card.style.setProperty("--x", `${e.clientX - left}px`);
      card.style.setProperty("--y", `${e.clientY - top}px`);
    }
  });
}
