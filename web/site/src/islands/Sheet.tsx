import { HugeiconsIcon } from "@hugeicons/react";
import * as m from "motion/react-m";
import { useRef, useState } from "react";
import { Cancel, Menu } from "../icons.ts";
import { menus, plain, start } from "../nav.ts";
import { ease, Motion } from "./Motion.tsx";

/** The menu of small screens, for pages without a sidebar. */
export function Sheet() {
  const [open, setOpen] = useState(false);
  const dialog = useRef<HTMLDialogElement>(null);
  const show = () => {
    dialog.current?.showModal();
    setOpen(true);
  };
  const lines = menus.flatMap((menu) => [menu.label, ...menu.items]);

  return (
    <Motion>
      <button type="button" className="sheet-toggle" aria-label="Menu" onClick={show}>
        <HugeiconsIcon icon={Menu} size={22} aria-hidden />
      </button>
      <dialog ref={dialog} className="sheet" aria-label="Menu" onClose={() => setOpen(false)}>
        <button type="button" className="sheet-toggle" aria-label="Close" onClick={() => dialog.current?.close()}>
          <HugeiconsIcon icon={Cancel} size={22} aria-hidden />
        </button>
        <nav aria-label="Site">
          {lines.map((line, i) => (
            <m.div
              key={typeof line === "string" ? line : line.href}
              initial={false}
              animate={open ? { opacity: 1, y: 0 } : { opacity: 0, y: 14 }}
              transition={{ duration: 0.5, ease, delay: open ? 0.02 * i : 0 }}
            >
              {typeof line === "string" ? (
                <h2>{line}</h2>
              ) : (
                <a href={line.href}>
                  <HugeiconsIcon icon={line.icon} size={18} aria-hidden />
                  {line.label}
                </a>
              )}
            </m.div>
          ))}
          {plain.map((link) => (
            <a key={link.href} href={link.href}>
              {link.label}
            </a>
          ))}
          <a className="button primary" href={start}>
            Get started
          </a>
        </nav>
      </dialog>
    </Motion>
  );
}
