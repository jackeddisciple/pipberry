/** How many ms would go by in all if time went on as slowly as in the middle. */
const CRAWL = 1.3;
/** The share of the time after which it is slowest. */
const TURN = 0.44;

/** Goes through the ms from one to the other, slower and slower towards the middle, and then faster again. */
export const pace = (from: number, middle: number, to: number) => (share: number) => {
  const x = share - TURN;
  const [far, end] = x < 0 ? [-TURN, from - middle] : [1 - TURN, to - middle];
  return middle + CRAWL * x + (end - CRAWL * far) * (x / far) ** 3;
};
