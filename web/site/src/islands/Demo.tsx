import { HugeiconsIcon } from "@hugeicons/react";
import type { Player } from "asciinema-player";
import * as m from "motion/react-m";
import { useEffect, useRef, useState } from "react";
import type { Chapter } from "../demo.ts";
import { Play } from "../icons.ts";
import { Motion } from "./Motion.tsx";

const clock = (s: number) => `${Math.floor(s / 60)}:${`${Math.floor(s % 60)}`.padStart(2, "0")}`;

interface Props {
  src: string;
  chapters: Chapter[];
  lasts: number;
}

export function Demo({ src, chapters, lasts }: Props) {
  const screen = useRef<HTMLDivElement>(null);
  const player = useRef<Player>(undefined);
  const [at, setAt] = useState<number>();
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    let gone = false;
    let timer: ReturnType<typeof setInterval>;
    import("asciinema-player")
      .then(({ create }) => {
        if (gone || !screen.current) return;
        const poster = chapters[5]?.at ?? 0;
        const made = create(src, screen.current, {
          fit: "width",
          preload: true,
          controls: true,
          theme: "pipberry",
          poster: `npt:${poster - 1}`,
          terminalFontFamily: '"Geist Mono Variable", ui-monospace, Menlo, monospace',
          markers: chapters.map((c) => [c.at, c.name]),
        });
        player.current = made;
        const look = () => setAt(chapters.findLastIndex((c) => c.at <= made.getCurrentTime() + 0.05));
        made.addEventListener("playing", () => {
          clearInterval(timer);
          timer = setInterval(look, 250);
        });
        for (const over of ["pause", "ended"] as const) made.addEventListener(over, () => clearInterval(timer));
      })
      .catch(() => setFailed(true));
    return () => {
      gone = true;
      clearInterval(timer);
      player.current?.dispose();
    };
  }, [src, chapters]);

  const jump = async (i: number) => {
    setAt(i);
    await player.current?.seek(chapters[i]?.at ?? 0);
    await player.current?.play();
  };

  return (
    <Motion>
      <div className="demo">
        <ol className="chapters" aria-label="Chapters">
          {chapters.map((c, i) => (
            <li key={c.name}>
              <button type="button" aria-current={i === at ? "step" : undefined} onClick={() => jump(i)}>
                {i === at && <m.span layoutId="chapter-lit" className="lit" />}
                <time>{clock(c.at)}</time>
                <span>{c.name}</span>
              </button>
            </li>
          ))}
        </ol>
        <div className="screen">
          <div>
            <div ref={screen} className="player" />
            {at === undefined && !failed && (
              <button type="button" className="play" aria-label="Play the recording" onClick={() => jump(0)}>
                <span>
                  <HugeiconsIcon icon={Play} size={30} aria-hidden />
                </span>
              </button>
            )}
          </div>
          <p className="demo-says">
            <HugeiconsIcon icon={Play} size={14} aria-hidden />
            <span>
              {failed ? "The player did not load. The script is linked above." : at === undefined ? `${clock(lasts)} from a planted bug to its proof` : chapters[at]?.says}
            </span>
          </p>
        </div>
      </div>
    </Motion>
  );
}
