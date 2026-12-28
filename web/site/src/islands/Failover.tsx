import { HugeiconsIcon } from "@hugeicons/react";
import { AnimatePresence, LayoutGroup } from "motion/react";
import * as m from "motion/react-m";
import { useEffect, useRef, useState } from "react";
import { Server } from "../icons.ts";
import { useLive } from "./live.ts";
import { Motion } from "./Motion.tsx";

interface Turn {
  at: Record<"a" | "b" | "c", number[]>;
  silent: boolean;
  lasts: number;
  says: string;
}

const steady = { a: [0, 3], b: [1, 4], c: [2, 5] };
const turns: [Turn, ...Turn[]] = [
  { at: steady, silent: false, lasts: 0, says: "every agent beats in the bucket" },
  { at: steady, silent: true, lasts: 1500, says: "b falls silent" },
  { at: { a: [0, 3, 1], b: [], c: [2, 5, 4] }, silent: true, lasts: 2200, says: "a and c claim its groups" },
  { at: steady, silent: false, lasts: 1800, says: "b is back and gets them handed over" },
];

/** Six groups on three agents, one of which dies and comes back. */
export function Failover() {
  const box = useRef<HTMLDivElement>(null);
  const [turn, setTurn] = useState(0);
  useLive(box, (on) => on && setTurn((t) => t || 1));
  const { at, silent, lasts, says } = turns[turn] ?? turns[0];

  useEffect(() => {
    if (turn === 0) return;
    const timer = setTimeout(() => setTurn((turn + 1) % turns.length), lasts);
    return () => clearTimeout(timer);
  }, [lasts, turn]);

  return (
    <Motion>
      <div ref={box} className="failover" role="img" aria-label="Three agents hold six groups. One dies, and the other two take over its groups until it is back.">
        <LayoutGroup>
          {(["a", "b", "c"] as const).map((who) => {
            const gone = silent && who === "b";
            return (
              <div key={who} className={`peer ${gone ? "gone" : ""}`}>
                <span className="peer-name">
                  <HugeiconsIcon icon={Server} size={16} aria-hidden />
                  agent {who}
                  {!gone && <i className="beat" />}
                </span>
                <span className="groups">
                  {at[who].map((g) => (
                    <m.span
                      key={g}
                      layoutId={`g${g}`}
                      className={`group ${steady[who].includes(g) ? "" : "moved"}`}
                      transition={{ type: "spring", stiffness: 170, damping: 22, delay: g * 0.04 }}
                    >
                      g{g}
                    </m.span>
                  ))}
                </span>
                {gone && turn === 1 && <m.i className="lease" initial={{ scaleX: 0 }} animate={{ scaleX: 1 }} transition={{ duration: lasts / 1000, ease: "linear" }} />}
              </div>
            );
          })}
        </LayoutGroup>
        <AnimatePresence mode="wait" initial={false}>
          <m.span key={says} className="failover-says" initial={{ opacity: 0, y: 6 }} animate={{ opacity: 1, y: 0 }} exit={{ opacity: 0, y: -6 }} transition={{ duration: 0.2 }}>
            {says}
          </m.span>
        </AnimatePresence>
      </div>
    </Motion>
  );
}
