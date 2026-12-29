import { animate } from "motion";
import { pace } from "./pace.ts";

const SECONDS = 6.5;

for (const box of document.querySelectorAll<HTMLElement>("[data-finish]")) {
  const card = box.closest<HTMLElement>("[data-live]");
  const clock = box.querySelector("[data-clock]");
  if (!card || !clock) continue;
  const { from, middle, to } = JSON.parse(box.dataset.finish ?? "{}") as Record<"from" | "middle" | "to", number>;
  const time = pace(from, middle, to);
  const racers = [...box.querySelectorAll<HTMLElement>("[data-lands]")];
  const show = (ms: number) => {
    card.style.setProperty("--t", ms.toFixed(4));
    clock.textContent = `${Math.max(0, ms).toFixed(3)} ms`;
  };
  const race = (ms: number) => {
    show(ms);
    for (const racer of racers) racer.dataset.now = ms < Number(racer.dataset.lands) ? "comes" : "landed";
  };

  let running = false;
  card.addEventListener("live", async (e) => {
    if (running || !(e as CustomEvent<boolean>).detail) return;
    running = true;
    card.setAttribute("data-running", "");
    await animate(to, from, { duration: 0.6, ease: "easeInOut", onUpdate: show });
    await animate(0, 1, { duration: SECONDS, ease: "linear", onUpdate: (share) => race(time(share)) });
    for (const racer of racers) delete racer.dataset.now;
    card.style.removeProperty("--t");
    card.removeAttribute("data-running");
    running = false;
  });
}
