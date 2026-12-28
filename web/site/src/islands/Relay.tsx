import { HugeiconsIcon } from "@hugeicons/react";
import { AnimatePresence } from "motion/react";
import * as m from "motion/react-m";
import { type CSSProperties, type ReactNode, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Analytics, Bucket, Card, Cart, Invoice, Shield, Truck } from "../icons.ts";
import { useLive, useStill } from "./live.ts";
import { ease, Motion } from "./Motion.tsx";
import { after, before, count, EVERY, type Event, event, lasts, readers, SEEN, type Step, writers } from "./relay.ts";

const writes = [Cart, Card, Truck];
const reads = [Invoice, Shield, Analytics];

/** The ways between the services, Pipberry and the bucket, for the lines and for what goes along them. */
interface Ways {
  in: string[];
  down: string;
  out: string[];
  /** What is seen of the way down. */
  stem: string;
  /** How wide a line of the bucket is. */
  row: number;
}

const useBrowserLayoutEffect = typeof window === "undefined" ? useEffect : useLayoutEffect;

export function Relay({ children }: { children?: ReactNode }) {
  const box = useRef<HTMLDivElement>(null);
  const [ways, setWays] = useState<Ways>();
  const [kept, setKept] = useState(before);
  const [wrote, setWrote] = useState(() => writers.map((_, i) => before.find((e) => e.from === i)));
  const [heard, setHeard] = useState(before[0]);
  const [now, setNow] = useState<{ step: Step; event?: Event }>();
  const [watched, setWatched] = useState(false);
  const [wish, setWish] = useState<number | "loss">();
  const [since, setSince] = useState(0);
  const still = useStill();
  useLive(box, setWatched);

  useBrowserLayoutEffect(() => {
    const el = box.current;
    if (!el) return;
    const measure = new ResizeObserver(() => setWays(survey(el)));
    measure.observe(el);
    return () => measure.disconnect();
  }, []);

  const last = kept[0]?.n ?? 0;
  const following = (from: number) => event(last + 1, from, (wrote[from]?.turn ?? 0) + 1);
  const keep = (e: Event) => {
    setKept((k) => [e, ...k].slice(0, SEEN));
    setWrote((w) => w.map((was, i) => (i === e.from ? e : was)));
  };

  // What has begun is played to its end. More only follows while somebody looks on, or asks for it.
  const going = now !== undefined || (!still && (watched || wish !== undefined));
  useEffect(() => {
    if (!going) return;
    const go = () => {
      if (!now) {
        const loss = wish === "loss" || (wish === undefined && since >= EVERY);
        setWish(undefined);
        setSince(loss ? 0 : since + 1);
        const turn = ((kept[0]?.from ?? 0) + 1) % writers.length;
        return setNow(loss ? { step: "lost" } : { step: "written", event: following(typeof wish === "number" ? wish : turn) });
      }
      const step = after(now.step);
      if (step === "committed" && now.event) keep(now.event);
      if (step === "done" && now.event) setHeard(now.event);
      setNow(step && { ...now, step });
    };
    const timer = setTimeout(go, now ? lasts(now.step) : 120);
    return () => clearTimeout(timer);
  });

  const write = (from: number) => {
    if (!still) return setWish(from);
    const e = following(from);
    keep(e);
    setHeard(e);
  };

  const step = now?.step;
  const saying = (i: number) => {
    if (now?.event?.from !== i || step === "done") return wrote[i]?.short ?? "";
    return step === "written" || step === "stored" ? "Writing" : "Committed";
  };
  const lost = step === "lost";
  const safe = lost || step === "replaced";

  return (
    <Motion>
      <div ref={box} className={`relay ${ways ? "ready" : ""} ${lost ? "lost" : ""} ${safe ? "safe" : ""}`}>
        <svg className="ways" width="100%" height="100%" aria-hidden="true">
          {ways && [...ways.in, ...ways.out, ways.stem].map((d) => <path key={d} d={d} />)}
        </svg>
        <div className="apps">
          <div className="apps-side">
            <p>Services write</p>
            {writers.map((name, i) => (
              <button
                key={name}
                type="button"
                className={`app ${now?.event?.from === i && step !== "done" ? "on" : ""}`}
                data-way="in"
                onClick={() => write(i)}
                onPointerEnter={(e) => e.pointerType !== "touch" && now?.event?.from !== i && !still && write(i)}
              >
                <App icon={writes[i]} name={name} says={saying(i)} />
              </button>
            ))}
          </div>
          <div className="hub" data-way="hub" onPointerEnter={(e) => e.pointerType !== "touch" && !still && setWish("loss")}>
            <m.div
              className="hub-tile"
              initial={false}
              animate={lost ? { opacity: 0, scale: 0.7 } : { opacity: 1, scale: step === "stored" || step === "read" ? 1.06 : 1 }}
              transition={lost ? { duration: 0.35, ease } : { type: "spring", stiffness: 380, damping: 22 }}
            >
              {children}
            </m.div>
            <span className="hub-name" data-way="name">
              <Says text={lost ? "Server lost" : step === "replaced" ? "Replaced" : "Pipberry"} />
            </span>
          </div>
          <div className="apps-side">
            <p>Services read</p>
            {readers.map((name, i) => (
              <div key={name} className={`app ${step === "done" ? "on" : ""}`} data-way="out">
                <App icon={reads[i]} name={name} says={heard?.leads[i] ?? ""} />
              </div>
            ))}
          </div>
          <span className="hint" aria-hidden="true" />
        </div>
        <div className="keep">
          <div className="keep-bar">
            <HugeiconsIcon icon={Bucket} size={18} aria-hidden />
            <strong>Your bucket</strong>
            <span>
              <Says text={safe ? `All ${count(last)} still here` : `${count(last)} events`} />
            </span>
          </div>
          <ol data-way="row">
            <AnimatePresence initial={false}>
              {kept.map((e, i) => {
                const y = i + (step === "stored" ? 1 : 0);
                return (
                  <m.li
                    key={e.n}
                    className={y === 0 ? "fresh" : ""}
                    style={{ "--row": y } as CSSProperties}
                    initial={{ y: "0rem", scale: 1 }}
                    animate={{ y: `${y * 3.125}rem`, scale: 1 - y * 0.025 }}
                    exit={{ opacity: 0 }}
                    transition={{ duration: 0.55, ease }}
                  >
                    <m.div
                      initial={ways ? { clipPath: `inset(7px ${ways.row / 2 - 15}px round 15px)` } : false}
                      animate={{ clipPath: "inset(0px 0px round 14px)" }}
                      transition={{ duration: 0.7, ease }}
                    >
                      <m.span className="disc" initial={ways ? { x: ways.row / 2 - 25 } : false} animate={{ x: 0 }} transition={{ duration: 0.7, ease }}>
                        <Kind of={e} size={16} />
                      </m.span>
                      <m.span initial={{ opacity: 0 }} animate={{ opacity: 1 }} transition={{ duration: 0.4, delay: 0.15 }}>
                        {e.what} <i>{e.about}</i>
                      </m.span>
                      <small>{count(e.n)}</small>
                    </m.div>
                  </m.li>
                );
              })}
            </AnimatePresence>
          </ol>
        </div>
        {ways && step === "written" && <Disc event={now?.event} way={ways.in[now?.event?.from ?? 0]} seconds={lasts("written") / 1000} />}
        {ways && step === "stored" && <Disc event={now?.event} way={ways.down} seconds={lasts("stored") / 1000} />}
        {ways && step === "read" && ways.out.map((way, i) => <Disc key={way} event={now?.event} way={way} seconds={lasts("read") / 1000 - 0.12} delay={i * 0.06} small />)}
      </div>
    </Motion>
  );
}

function App({ icon, name, says }: { icon?: typeof Cart | undefined; name: string; says: string }) {
  return (
    <>
      <span className="tile">{icon && <HugeiconsIcon icon={icon} size={18} aria-hidden />}</span>
      <span className="app-text">
        <strong>{name}</strong>
        <small>
          <Says text={says} />
        </small>
      </span>
    </>
  );
}

function Says({ text }: { text: string }) {
  return (
    <AnimatePresence mode="wait" initial={false}>
      <m.span key={text} className="says" initial={{ opacity: 0, y: 5 }} animate={{ opacity: 1, y: 0 }} exit={{ opacity: 0, y: -5 }} transition={{ duration: 0.16 }}>
        {text}
      </m.span>
    </AnimatePresence>
  );
}

function Kind({ of, size }: { of: Event; size: number }) {
  return <HugeiconsIcon icon={writes[of.from] ?? Cart} size={size} aria-hidden />;
}

function Disc({ event, way, seconds, delay = 0, small = false }: { event?: Event | undefined; way?: string | undefined; seconds: number; delay?: number; small?: boolean }) {
  if (!event || !way) return null;
  return (
    <m.span
      className={`disc flying ${small ? "small" : ""}`}
      style={{ offsetPath: `path("${way}")` }}
      initial={{ offsetDistance: "0%", opacity: 0 }}
      animate={{ offsetDistance: "100%", opacity: 1 }}
      transition={{ duration: seconds, delay, ease: [0.45, 0, 0.3, 1], opacity: { duration: 0.12, delay } }}
      aria-hidden="true"
    >
      <Kind of={event} size={small ? 12 : 16} />
    </m.span>
  );
}

/** Finds the ways, from where the page has put what they join. */
function survey(box: HTMLElement): Ways {
  const { left, top } = box.getBoundingClientRect();
  const places = (name: string, side: number) =>
    [...box.querySelectorAll(`[data-way="${name}"]`)].map((el) => {
      const r = el.getBoundingClientRect();
      return { x: Math.round(r.left - left + r.width * side), y: Math.round(r.top - top + r.height / 2), top: r.top - top, bottom: r.bottom - top, width: r.width };
    });
  const [[hub], [name], [row]] = [places("hub", 0.5), places("name", 0.5), places("row", 0.5)];
  if (!hub || !name || !row) throw new Error("there is nothing to join");
  const curve = (a: { x: number; y: number }, b: { x: number; y: number }) => `M${a.x} ${a.y}C${(a.x + b.x) / 2} ${a.y} ${(a.x + b.x) / 2} ${b.y} ${b.x} ${b.y}`;
  return {
    in: places("in", 1).map((p) => curve(p, hub)),
    out: places("out", 0).map((p) => curve(hub, p)),
    down: `M${hub.x} ${hub.y}V${row.top + 22}`,
    stem: `M${hub.x} ${name.bottom + 8}V${row.top}`,
    row: row.width,
  };
}
