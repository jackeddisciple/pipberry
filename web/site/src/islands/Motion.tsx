import { LazyMotion, MotionConfig, type Transition } from "motion/react";
import type { ReactNode } from "react";

export { ease } from "./ease.ts";

const features = () => import("./features.ts").then((f) => f.default);

export const spring = { type: "spring", stiffness: 320, damping: 32 } as const;

/** Loads what animates after the page is there, and holds still for who asks for it. */
export function Motion({ children, transition = spring }: { children: ReactNode; transition?: Transition }) {
  return (
    <LazyMotion features={features} strict>
      <MotionConfig reducedMotion="user" transition={transition}>
        {children}
      </MotionConfig>
    </LazyMotion>
  );
}
