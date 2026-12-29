import type { SVGProps } from "react";
import { leaves, pips } from "../logo.ts";

/** The berry of the logo as one that can lean over, give way and lift its leaves. How it does so is in styles/berry.css. */
export function Berry(props: SVGProps<SVGSVGElement>) {
  return (
    <svg className="berry" viewBox="0 0 100 100" aria-hidden="true" {...props}>
      {leaves.map((leaf) => (
        <path key={leaf.d} {...leaf} />
      ))}
      {pips.map((pip) => (
        <circle key={`${pip.cx} ${pip.cy}`} {...pip} />
      ))}
    </svg>
  );
}
