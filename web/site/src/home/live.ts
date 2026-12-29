/**
 * Nothing on this page moves by itself but the berry of the heading. What is marked with data-live rests as a finished picture, and
 * tells how it came about when somebody points at it or reaches it by keyboard. Where nobody can point,
 * it does so once, when it is scrolled to, and again when it is tapped.
 */
import { type AnimationPlaybackControls, animate, inView } from "motion";
import { ease } from "../islands/ease.ts";

const ONCE = 5000;
const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
const canPoint = matchMedia("(hover: hover)").matches;

if (!still) for (const el of document.querySelectorAll<HTMLElement>("[data-live]")) enliven(el);

function enliven(el: HTMLElement) {
  const film = el.querySelector("video");
  if (film) project(el, film);
  let on = false;
  let glide: AnimationPlaybackControls | undefined;
  let speed = 0;

  const tell = (now: boolean) => {
    if (now === on) return;
    on = now;
    el.dispatchEvent(new CustomEvent("live", { detail: on }));
    if (on) {
      el.setAttribute("data-on", "");
      story(el);
      count(el);
    }
    // What goes round and round gathers speed, and runs out softly.
    const endless = el.getAnimations({ subtree: true }).filter((a) => a.effect?.getTiming().iterations === Infinity);
    glide?.stop();
    glide = animate(speed, on ? 1 : 0, {
      duration: on ? 0.4 : 0.8,
      ease: "easeOut",
      onUpdate: (s) => {
        speed = s;
        for (const a of endless) a.playbackRate = Math.max(0.01, s);
      },
      onComplete: () => el.toggleAttribute("data-on", on),
    });
  };

  el.addEventListener("pointerenter", (e) => e.pointerType !== "touch" && tell(true));
  el.addEventListener("pointerleave", (e) => e.pointerType !== "touch" && tell(false));
  el.addEventListener("focusin", (e) => (e.target as Element).matches(":focus-visible") && tell(true));
  el.addEventListener("focusout", (e) => !el.contains(e.relatedTarget as Node | null) && tell(canPoint && el.matches(":hover")));

  let timer: ReturnType<typeof setTimeout>;
  const once = () => {
    clearTimeout(timer);
    tell(false);
    tell(true);
    timer = setTimeout(() => tell(false), ONCE);
  };
  el.addEventListener("click", (e) => (e as PointerEvent).pointerType === "touch" && once());
  if (!canPoint) {
    inView(
      el,
      () => {
        once();
      },
      { amount: 0.6 },
    );
  }
}

/** Plays what is told once, and leaves the finished picture. */
function story(el: HTMLElement) {
  if (el.hasAttribute("data-told")) return;
  el.setAttribute("data-told", "");
  const parts = el.getAnimations({ subtree: true }).filter((a) => a.effect?.getTiming().iterations !== Infinity);
  Promise.allSettled(parts.map((a) => a.finished)).then(() => el.removeAttribute("data-told"));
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
