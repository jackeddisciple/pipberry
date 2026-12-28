/** From 0 to 1 between two times, starting and stopping softly. */
export const ease = (from: number, to: number, at: number) => {
  const x = Math.min(1, Math.max(0, (at - from) / (to - from)));
  return x * x * (3 - 2 * x);
};
export const mix = (a: number, b: number, x: number) => a + (b - a) * x;
