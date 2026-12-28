import { animate, useMotionValue, useTransform } from "motion/react";
import * as m from "motion/react-m";
import { useEffect, useId, useState } from "react";
import type { Spend } from "../facts.ts";
import { useStill } from "./live.ts";
import { ease, Motion } from "./Motion.tsx";

const dollars = (n: number) => `$${Math.round(n).toLocaleString("en-US")}`;

/** What S3 asks in a month, out of the table in the docs. */
export function Cost({ spend }: { spend: Spend }) {
  const [flush, setFlush] = useState("250ms");
  const [group, setGroup] = useState(spend.groups.length - 1);
  const price = spend.dollars[flush]?.[group] ?? 0;
  const most = Math.max(...Object.values(spend.dollars).flat());
  const still = useStill();
  const value = useMotionValue(price);
  const text = useTransform(value, dollars);

  useEffect(() => {
    const run = animate(value, price, still ? { duration: 0 } : { duration: 0.7, ease });
    return () => run.stop();
  }, [price, still, value]);

  return (
    <Motion>
      <div className="cost">
        <div className="cost-picks">
          <Pick label="Flush every" options={spend.flushes.map((f) => ({ value: f, label: f.replace(/(\d)([a-z])/, "$1 $2") }))} value={flush} onPick={setFlush} />
          <Pick label="Groups for 64 partitions" options={spend.groups.map((g, i) => ({ value: `${i}`, label: `${g}` }))} value={`${group}`} onPick={(v) => setGroup(Number(v))} />
        </div>
        <output className="price">
          <m.b>{text}</m.b>
          <span>a month in requests to S3</span>
          <i className="price-bar">
            <m.i initial={false} animate={{ scaleX: Math.max(0.006, price / most) }} transition={{ duration: still ? 0 : 0.7, ease }} />
          </i>
        </output>
      </div>
    </Motion>
  );
}

interface PickProps {
  label: string;
  options: { value: string; label: string }[];
  value: string;
  onPick: (value: string) => void;
}

function Pick({ label, options, value, onPick }: PickProps) {
  const id = useId();
  return (
    <fieldset className="pick">
      <legend>{label}</legend>
      <div>
        {options.map((o) => (
          <label key={o.value}>
            <input type="radio" name={id} value={o.value} checked={o.value === value} onChange={() => onPick(o.value)} />
            {o.value === value && <m.span layoutId={`${id}-lit`} className="lit" />}
            <span>{o.label}</span>
          </label>
        ))}
      </div>
    </fieldset>
  );
}
