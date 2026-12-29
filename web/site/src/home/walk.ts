/**
 * The walk of the berry over the numbers. It has two pips at the bottom and goes on them, one after the other. How it
 * holds itself follows from how far it has come, so it goes as fast as they go by, and backwards when they are pulled
 * back. Lengths are in heights of the berry, angles in degrees.
 */

/** How far a step takes it, how far its feet are from its middle, and how high it hops with each step. */
export const STEP = 0.42;
const FOOT = 0.1;
const HOP = 0.025;
/** How far it leans over its foot and ahead, how far at most when it has to hurry, and how far its leaves go. */
const SWAY = 12;
const AHEAD = 3;
const HURRY = 14;
const FLAP = 14;

/** `pace` is 1 when the numbers go by as they do by themselves. */
export function stride(way: number, pace: number) {
  const much = Math.min(1, Math.abs(pace));
  const foot = Math.sin((Math.PI * way) / STEP);
  const lean = much * SWAY * foot + Math.min(HURRY, Math.max(-HURRY, AHEAD * pace));
  return {
    lean,
    rise: FOOT * Math.abs(Math.sin((lean * Math.PI) / 180)) + much * HOP * Math.abs(foot),
    leaf: -much * FLAP * Math.cos((2 * Math.PI * way) / STEP),
  };
}
