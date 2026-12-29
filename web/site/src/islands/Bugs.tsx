import { HugeiconsIcon } from "@hugeicons/react";
import { AnimatePresence } from "motion/react";
import * as m from "motion/react-m";
import { type CSSProperties, type KeyboardEvent, useId, useRef, useState } from "react";
import type { Bug } from "../facts.ts";
import { ArrowRight, Bug as Beetle } from "../icons.ts";
import { Berry } from "../parts/Berry.tsx";
import { useLive } from "./live.ts";
import { ease, Motion } from "./Motion.tsx";

const ticks = Array.from({ length: 96 }, (_, i) => i);
const count = (n: number) => n.toLocaleString("en-US");
const sentence = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

/** The planted bugs: what each does, what notices, and how little is left of the run. */
export function Bugs({ bugs }: { bugs: Bug[] }) {
  const [at, setAt] = useState(0);
  /** How often the berry has gone over the events of a run. */
  const [rounds, setRounds] = useState(0);
  const wish = useRef<ReturnType<typeof setTimeout>>(undefined);
  const list = useRef<HTMLDivElement>(null);
  const panel = useRef<HTMLDivElement>(null);
  const id = useId();
  const again = () => setRounds((n) => n + 1);
  useLive(panel, (on) => on && !panel.current?.querySelector(".ticks")?.getAnimations({ subtree: true }).length && again());
  const bug = bugs[at];
  if (!bug) return null;

  const show = (i: number) => {
    clearTimeout(wish.current);
    again();
    setAt(i);
  };
  const keys = (e: KeyboardEvent) => {
    const to = { ArrowDown: at + 1, ArrowRight: at + 1, ArrowUp: at - 1, ArrowLeft: at - 1, Home: 0, End: bugs.length - 1 }[e.key];
    if (to === undefined) return;
    e.preventDefault();
    const next = (to + bugs.length) % bugs.length;
    show(next);
    list.current?.querySelectorAll<HTMLElement>("[role=tab]")[next]?.focus();
  };

  const kept = Math.max(1, Math.round((ticks.length * bug.left) / bug.events));
  return (
    <Motion>
      <div className="bugs">
        <div ref={list} className="bug-list" role="tablist" aria-label="Planted bugs" aria-orientation="vertical" onKeyDown={keys}>
          {bugs.map((b, i) => (
            <button
              key={b.name}
              type="button"
              role="tab"
              id={`${id}-${i}`}
              aria-selected={i === at}
              aria-controls={`${id}-panel`}
              tabIndex={i === at ? 0 : -1}
              onClick={() => show(i)}
              onPointerEnter={(e) => {
                clearTimeout(wish.current);
                if (e.pointerType !== "touch") wish.current = setTimeout(() => show(i), 110);
              }}
              onPointerLeave={() => clearTimeout(wish.current)}
            >
              {i === at && <m.span layoutId={`${id}-lit`} className="lit" />}
              <span>{b.name}</span>
              <small>{b.breaks}</small>
            </button>
          ))}
        </div>
        <div ref={panel} className="bug" role="tabpanel" id={`${id}-panel`} aria-labelledby={`${id}-${at}`} data-live="">
          <AnimatePresence mode="wait" initial={false}>
            <m.div key={bug.name} initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} exit={{ opacity: 0, y: -8 }} transition={{ duration: 0.22, ease }}>
              <p className="bug-name">
                <span className="tile">
                  <HugeiconsIcon icon={Beetle} size={18} aria-hidden />
                </span>
                <code>{bug.name}</code>
              </p>
              <p className="bug-does">{sentence(bug.does)}.</p>
              <dl>
                <div>
                  <dt>Breaks {bug.breaks}</dt>
                  <dd>{bug.rule}.</dd>
                </div>
                <div>
                  <dt>Found after</dt>
                  <dd>
                    {bug.median} {bug.median === 1 ? "seed" : "seeds"}, at the median
                  </dd>
                </div>
              </dl>
              <div className="shrink">
                <p>
                  <span>
                    <b>{count(bug.events)}</b> events in the run that failed
                  </span>
                  <span className="shrunk">
                    <b>{count(bug.left)}</b> left to read
                  </span>
                </p>
                <div key={rounds} className={`ticks ${rounds ? "asked" : ""}`} style={{ "--kept": kept / ticks.length } as CSSProperties} aria-hidden="true">
                  {ticks.map((i) => (
                    <i key={i} className={i < kept ? "kept" : ""} style={{ "--at": i / ticks.length } as CSSProperties} />
                  ))}
                  <span className="roller">
                    <Berry />
                  </span>
                </div>
              </div>
              <div className="bug-links">
                <a className="more" href={bug.href}>
                  Read what is left of it
                  <HugeiconsIcon icon={ArrowRight} size={16} aria-hidden />
                </a>
                <a className="more" href={bug.beside}>
                  See it beside a run without the bug
                  <HugeiconsIcon icon={ArrowRight} size={16} aria-hidden />
                </a>
              </div>
            </m.div>
          </AnimatePresence>
        </div>
      </div>
    </Motion>
  );
}
