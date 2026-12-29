import { HugeiconsIcon } from "@hugeicons/react";
import { AnimatePresence } from "motion/react";
import * as m from "motion/react-m";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { Bucket, Crown, Server } from "../icons.ts";
import { useLive, useStill } from "./live.ts";
import { Motion } from "./Motion.tsx";
import { type Act, acts, agents, last, lasts, type Put, phases, record, scene, standing, way } from "./story.ts";

const says: Record<Act, [title: string, text: string]> = {
  commit: ["Commit", "The owner creates the next record. The store takes it only if nobody has."],
  lost: ["A lost answer", "No answer is not a no. The owner reads the record back, finds its own, and only then says yes."],
  takeover: ["Takeover", "The owner dies. Two agents want its log, and the store lets exactly one of them have it."],
  fenced: ["Fenced", "The old owner wakes up and writes on. Its slot is taken, so it learns that it was replaced."],
};

const wide = { width: 92, height: 66, step: 124, top: 108, agents: 300, spots: [0.18, 0.5, 0.82], head: 0.6 };
const narrow = { width: 64, height: 54, step: 82, top: 96, agents: 272, spots: [0.17, 0.5, 0.83], head: 0.64 };

/** After its last phase an act rests until somebody looks on. */
const rest = last + 1;

/** The chain is there to be followed, so it moves slower than what answers to a pointer. */
const calm = { type: "spring", stiffness: 190, damping: 25 } as const;

const useBrowserLayoutEffect = typeof window === "undefined" ? useEffect : useLayoutEffect;

export function Stage() {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const [at, setAt] = useState({ turn: -1, phase: rest });
  const [toured, setToured] = useState(false);
  const wish = useRef<ReturnType<typeof setTimeout>>(undefined);
  const still = useStill();
  useLive(box, setToured);

  useBrowserLayoutEffect(() => {
    const el = box.current;
    if (!el) return;
    const measure = new ResizeObserver(() => setWidth(el.clientWidth));
    measure.observe(el);
    return () => measure.disconnect();
  }, []);

  // An act that has begun is played to its end. The next one only follows while somebody looks on.
  const going = at.phase < rest || toured;
  useEffect(() => {
    if (!going) return;
    const { act } = scene(at.turn);
    const wait = at.phase === rest ? 150 : (phases[act][at.phase + 1] ?? lasts[act]) - (phases[act][at.phase] ?? 0);
    const timer = setTimeout(() => setAt((a) => (a.phase < rest ? { ...a, phase: a.phase + 1 } : { turn: a.turn + 1, phase: 0 })), wait);
    return () => clearTimeout(timer);
  }, [at, going]);

  const play = (act: Act) =>
    setAt((a) => {
      let turn = a.turn + 1;
      while (scene(turn).act !== act) turn++;
      return { turn, phase: still ? rest : 0 };
    });
  // Whoever only passes over an act on the way to another does not start it.
  const point = (act: Act) => {
    clearTimeout(wish.current);
    wish.current = setTimeout(() => play(act), 120);
  };

  const now = scene(at.turn);
  const g = width < 720 ? narrow : wide;
  const w = width || 1200;
  const head = Math.round(w * g.head);
  const x = (slot: number) => head - (now.next - slot) * g.step;
  const landed = at.phase >= 1;
  const newest = landed ? now.next : now.next - 1;
  const shown = Math.ceil(head / g.step) + 1;
  const slots = Array.from({ length: shown }, (_, i) => newest - shown + 1 + i);
  const spot = (who: Put["agent"]) => w * (g.spots[agents.indexOf(who)] ?? 0);

  return (
    <Motion transition={calm}>
      <div className="stage">
        {/* Whoever only scrolls by gets to see one act, which is played to its end. */}
        <div ref={box} className={`scene ${width ? "ready" : ""}`} data-live="1000">
          <div className="scene-label">
            <HugeiconsIcon icon={Bucket} size={16} aria-hidden />
            <span>your bucket</span>
            <code>cg/orders.g0/log/</code>
          </div>
          {/* Motion loads after the first look at the page, and would keep the places from before the box was measured. */}
          <div key={width} role="img" aria-label="Three agents share one log in a bucket. Whoever creates its next record goes on, everybody else is refused.">
            <m.div className="glow" style={{ left: head }} animate={{ opacity: at.phase === 1 || at.phase === 2 ? 1 : 0.55 }} transition={{ duration: 0.8 }} />
            <svg className="beams" width={w} height="100%" aria-hidden="true">
              <AnimatePresence>
                {now.puts.map((put) => (
                  <Beam
                    key={`${at.turn}-${put.agent}`}
                    put={put}
                    phase={at.phase}
                    delay={((phases[now.act][1] ?? way) - way) / 1000}
                    from={[spot(put.agent), g.agents - 6]}
                    to={[x(put.slot) + (now.puts.filter((p) => p.slot === put.slot).length > 1 ? (spot(put.agent) > x(put.slot) ? 14 : -14) : 0), g.top + g.height + 8]}
                  />
                ))}
              </AnimatePresence>
            </svg>
            {[0, 1, 2, 3].map((i) => (
              <span
                key={i}
                className={`slot ${i === 0 && !landed && at.turn >= 0 ? "wanted" : ""}`}
                style={{ left: head + i * g.step, top: g.top, width: g.width, height: g.height, opacity: i === 0 ? 1 : 0.5 / i }}
              >
                {i === 0 ? now.next : ""}
              </span>
            ))}
            <AnimatePresence initial={false}>
              {slots.map((slot) => {
                const r = record(slot);
                return (
                  <m.div
                    key={slot}
                    className={`block ${r.kind} ${slot === newest ? "fresh" : ""}`}
                    style={{ top: g.top, width: g.width, height: g.height, marginLeft: -g.width / 2 }}
                    initial={{ opacity: 0, scale: 0.7, x: x(slot) }}
                    animate={{ opacity: 1, scale: 1, x: x(slot) }}
                    exit={{ opacity: 0 }}
                  >
                    <b>{slot}</b>
                    <small>{r.kind === "epoch" ? `epoch ${r.epoch}` : `by ${r.by}`}</small>
                  </m.div>
                );
              })}
            </AnimatePresence>
            {agents.map((who) => {
              const { role, says: text } = standing(now, at.phase, who);
              return (
                <m.div
                  key={who}
                  className={`agent ${role}`}
                  style={{ left: spot(who), top: g.agents }}
                  initial={false}
                  animate={{ opacity: role === "gone" ? 0.4 : 1, scale: role === "gone" ? 0.96 : 1 }}
                >
                  <span className="tile">
                    <HugeiconsIcon icon={role === "owner" ? Crown : Server} size={18} aria-hidden />
                    {role !== "gone" && <i className="beat" />}
                  </span>
                  <span className="agent-text">
                    <strong>agent {who}</strong>
                    <AnimatePresence mode="wait" initial={false}>
                      <m.small key={text} initial={{ opacity: 0, y: 5 }} animate={{ opacity: 1, y: 0 }} exit={{ opacity: 0, y: -5 }} transition={{ duration: 0.16 }}>
                        {text}
                      </m.small>
                    </AnimatePresence>
                  </span>
                </m.div>
              );
            })}
          </div>
          <span className="hint" aria-hidden="true" />
        </div>
        <ol className="acts">
          {acts.map((act) => {
            const on = at.turn >= 0 && now.act === act;
            return (
              <li key={act}>
                <button
                  type="button"
                  className={on ? "on" : ""}
                  aria-current={on ? "step" : undefined}
                  onClick={() => play(act)}
                  onPointerEnter={(e) => e.pointerType !== "touch" && point(act)}
                  onPointerLeave={() => clearTimeout(wish.current)}
                >
                  <span className="act-time">
                    {on && <m.i key={at.turn} initial={{ scaleX: still ? 1 : 0 }} animate={{ scaleX: 1 }} transition={{ duration: lasts[act] / 1000, ease: "linear" }} />}
                  </span>
                  <strong>{says[act][0]}</strong>
                  <span>{says[act][1]}</span>
                </button>
              </li>
            );
          })}
        </ol>
      </div>
    </Motion>
  );
}

interface BeamProps {
  put: Put;
  phase: number;
  /** After how many s it leaves. */
  delay: number;
  from: [number, number];
  to: [number, number];
}

const answers = { 200: ["200", "created"], 412: ["412", "taken"], lost: ["no answer"] };

/** A request on its way to a slot, and what comes back. */
function Beam({ put, phase, delay, from: [ax, ay], to: [sx, sy] }: BeamProps) {
  const up = `M${ax} ${ay}C${ax} ${ay - 70} ${sx} ${sy + 76} ${sx} ${sy}`;
  const down = `M${sx} ${sy}C${sx} ${sy + 76} ${ax} ${ay - 70} ${ax} ${ay}`;
  const back = put.answer === "lost" && phase >= 3;
  const kind = back ? "won" : put.answer === 200 ? "won" : put.answer === 412 ? "refused" : "silent";
  const [says, means] = back ? ["it is ours"] : answers[put.answer];
  const [cx, cy] = [(ax + sx) / 2, (ay + sy) / 2 + 2];
  return (
    <m.g exit={{ opacity: 0, transition: { duration: 0.3 } }}>
      {phase === 0 && <Comet d={up} delay={delay} />}
      {phase >= 1 && <m.path className={`beam ${kind}`} d={up} initial={{ opacity: 0 }} animate={{ opacity: 1 }} transition={{ duration: 0.3 }} />}
      {back && <Comet d={down} />}
      {phase >= 2 && (
        <m.g key={says} initial={{ opacity: 0, scale: 0.7 }} animate={{ opacity: 1, scale: 1 }} style={{ transformOrigin: `${cx}px ${cy}px` }}>
          <foreignObject x={cx - 60} y={cy - 14} width="120" height="28">
            <span className={`answer ${kind}`}>
              {says}
              {means && <span>{means}</span>}
            </span>
          </foreignObject>
        </m.g>
      )}
    </m.g>
  );
}

function Comet({ d, delay = 0 }: { d: string; delay?: number }) {
  const evenly = { duration: way / 1000, ease: "linear", delay } as const;
  return (
    <m.path
      className="comet"
      d={d}
      initial={{ pathLength: 0, pathOffset: 0, opacity: 0 }}
      animate={{ pathLength: [0, 0.3, 0.3, 0], pathOffset: [0, 0.1, 0.7, 1], opacity: [0, 1, 1, 0] }}
      transition={{ ...evenly, times: [0, 0.3, 0.8, 1], opacity: { ...evenly, times: [0, 0.1, 0.8, 1] } }}
    />
  );
}
