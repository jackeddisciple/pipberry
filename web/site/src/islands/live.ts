import { type RefObject, useEffect, useEffectEvent, useSyncExternalStore } from "react";

const reduced = "(prefers-reduced-motion: reduce)";
const onReduced = (tell: () => void) => {
  const query = matchMedia(reduced);
  query.addEventListener("change", tell);
  return () => query.removeEventListener("change", tell);
};

/** Whether to hold still. No at first, as in the page that was sent, or React finds a difference. */
export const useStill = () =>
  useSyncExternalStore(
    onReduced,
    () => matchMedia(reduced).matches,
    () => false,
  );

/** Says when somebody begins and stops to point at what the box is in. See home/live.ts. */
export function useLive(box: RefObject<HTMLElement | null>, told: (on: boolean) => void) {
  const tell = useEffectEvent(told);
  useEffect(() => {
    const el = box.current?.closest<HTMLElement>("[data-live]");
    if (!el) return;
    const hear = (e: Event) => tell((e as CustomEvent<boolean>).detail);
    el.addEventListener("live", hear);
    if (el.hasAttribute("data-on")) tell(true);
    return () => el.removeEventListener("live", hear);
  }, [box]);
}
