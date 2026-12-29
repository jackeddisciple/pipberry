import { HugeiconsIcon, type IconSvgElement } from "@hugeicons/react";
import * as m from "motion/react-m";
import { type KeyboardEvent, type ReactNode, useId, useRef, useState } from "react";
import { Api, Command, Source, Typescript } from "../icons.ts";
import { Motion } from "./Motion.tsx";

const tabs = [
  { key: "go", label: "Go", icon: Source },
  { key: "ts", label: "TypeScript", icon: Typescript },
  { key: "shell", label: "Terminal", icon: Command },
  { key: "http", label: "HTTP", icon: Api },
] as const satisfies { key: string; label: string; icon: IconSvgElement }[];

type Props = { [key in (typeof tabs)[number]["key"]]?: ReactNode };

export function Tabs(panels: Props) {
  const [at, setAt] = useState(0);
  const bar = useRef<HTMLDivElement>(null);
  const id = useId();

  const keys = (e: KeyboardEvent) => {
    const to = { ArrowRight: at + 1, ArrowLeft: at - 1, Home: 0, End: tabs.length - 1 }[e.key];
    if (to === undefined) return;
    e.preventDefault();
    const next = (to + tabs.length) % tabs.length;
    setAt(next);
    bar.current?.querySelectorAll<HTMLElement>("[role=tab]")[next]?.focus();
  };

  return (
    <Motion>
      <div className="window">
        <div ref={bar} className="window-bar" role="tablist" aria-label="Use it from" onKeyDown={keys}>
          {tabs.map((t, i) => (
            <button
              key={t.key}
              type="button"
              role="tab"
              id={`${id}-${i}`}
              aria-selected={i === at}
              aria-controls={`${id}-p${i}`}
              tabIndex={i === at ? 0 : -1}
              onClick={() => setAt(i)}
            >
              {i === at && <m.span layoutId={`${id}-lit`} className="lit" />}
              <HugeiconsIcon icon={t.icon} size={16} aria-hidden />
              <span>{t.label}</span>
            </button>
          ))}
        </div>
        <div className="panels">
          {tabs.map((t, i) => (
            <div key={t.key} role="tabpanel" id={`${id}-p${i}`} aria-labelledby={`${id}-${i}`} className={i === at ? "on" : ""} inert={i !== at}>
              {panels[t.key]}
            </div>
          ))}
        </div>
      </div>
    </Motion>
  );
}
