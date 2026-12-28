import { HugeiconsIcon } from "@hugeicons/react";
import { AnimatePresence } from "motion/react";
import * as m from "motion/react-m";
import { type KeyboardEvent, useEffect, useId, useRef, useState } from "react";
import { ArrowDown } from "../icons.ts";
import { menus, plain } from "../nav.ts";
import { Motion } from "./Motion.tsx";

const slide = {
  enter: (way: number) => ({ opacity: 0, x: way * 48, filter: "blur(4px)" }),
  here: { opacity: 1, x: 0, filter: "blur(0px)" },
  leave: (way: number) => ({ opacity: 0, x: way * -48, filter: "blur(4px)" }),
};

export function Nav() {
  const [open, setOpen] = useState<number>();
  const [way, setWay] = useState(0);
  const [at, setAt] = useState(0);
  const [lit, setLit] = useState<string>();
  const bar = useRef<HTMLElement>(null);
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined);
  const id = useId();
  const triggers = () => bar.current?.querySelectorAll<HTMLButtonElement>("[aria-expanded]") ?? [];

  const show = (i: number) => {
    clearTimeout(timer.current);
    setWay(open === undefined ? 0 : Math.sign(i - open));
    setAt((triggers()[i]?.offsetLeft ?? 0) - 12);
    setOpen(i);
    setLit(undefined);
  };
  const hide = () => {
    clearTimeout(timer.current);
    setOpen(undefined);
  };
  const soon = (wait: number, then: () => void) => {
    clearTimeout(timer.current);
    timer.current = setTimeout(then, wait);
  };

  useEffect(() => {
    if (open === undefined) return;
    const outside = (e: PointerEvent) => {
      if (!bar.current?.contains(e.target as Node)) setOpen(undefined);
    };
    document.addEventListener("pointerdown", outside);
    return () => document.removeEventListener("pointerdown", outside);
  }, [open]);

  /** An open menu comes right after its button, whatever the order in the page. */
  const keys = (e: KeyboardEvent) => {
    if (open === undefined) return;
    const trigger = triggers()[open];
    const links = [...(bar.current?.querySelectorAll<HTMLElement>(".nav-panel a") ?? [])];
    const from = links.indexOf(e.target as HTMLElement);
    const way = { ArrowDown: 1, ArrowUp: -1, Tab: e.shiftKey ? -1 : 1 }[e.key];
    if (e.key === "Escape") {
      trigger?.focus();
      hide();
    } else if (way && (from >= 0 || (e.target === trigger && way > 0))) {
      e.preventDefault();
      const to = links[from + way];
      (to ?? (from + way < 0 ? trigger : (trigger?.nextElementSibling as HTMLElement)))?.focus();
      if (!to && way > 0) hide();
    }
  };

  return (
    <Motion>
      <nav
        ref={bar}
        className="nav"
        aria-label="Site"
        onKeyDown={keys}
        onPointerLeave={(e) => e.pointerType === "mouse" && soon(160, hide)}
        onBlur={(e) => !e.currentTarget.contains(e.relatedTarget) && hide()}
      >
        {menus.map((menu, i) => (
          <button
            key={menu.label}
            type="button"
            aria-expanded={open === i}
            aria-controls={id}
            onPointerEnter={(e) => e.pointerType === "mouse" && soon(open === undefined ? 60 : 0, () => show(i))}
            onClick={(e) => (open === i && e.detail === 0 ? hide() : show(i))}
          >
            {menu.label}
            <HugeiconsIcon icon={ArrowDown} size={14} strokeWidth={2} aria-hidden />
          </button>
        ))}
        {plain.map((link) => (
          <a key={link.label} href={link.href}>
            {link.label}
          </a>
        ))}
        <div id={id}>
          <AnimatePresence>
            {open !== undefined && (
              <m.div
                className="nav-panel"
                initial={{ opacity: 0, y: -8, scale: 0.98, x: at }}
                animate={{ opacity: 1, y: 0, scale: 1, x: at }}
                exit={{ opacity: 0, y: -8, scale: 0.98, transition: { duration: 0.16 } }}
                onPointerEnter={() => clearTimeout(timer.current)}
              >
                <AnimatePresence mode="popLayout" initial={false} custom={way}>
                  <m.ul key={open} custom={way} variants={slide} initial="enter" animate="here" exit="leave" onPointerLeave={() => setLit(undefined)}>
                    {menus[open]?.items.map((item) => (
                      <li key={item.href}>
                        <a href={item.href} onPointerEnter={() => setLit(item.href)} onFocus={() => setLit(item.href)}>
                          {lit === item.href && <m.span className="lit" layoutId={`${id}-lit`} />}
                          <span className="tile">
                            <HugeiconsIcon icon={item.icon} size={18} aria-hidden />
                          </span>
                          <span>
                            <strong>{item.label}</strong>
                            <small>{item.says}</small>
                          </span>
                        </a>
                      </li>
                    ))}
                  </m.ul>
                </AnimatePresence>
              </m.div>
            )}
          </AnimatePresence>
        </div>
      </nav>
    </Motion>
  );
}
