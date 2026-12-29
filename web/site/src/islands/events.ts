/** What the top of the front page plays: services write events, the bucket keeps them, other services read them. */

export const writers = ["Checkout", "Payments", "Logistics"] as const;
export const readers = ["Billing", "Risk", "Analytics"] as const;

export interface Event {
  /** Events are numbered as they come in. */
  n: number;
  /** Which of the writers it is from, and how many that one wrote before it. */
  from: number;
  turn: number;
  what: string;
  /** What it is about: a sum or a place. */
  about: string;
  /** The same on the writer, where there is less room. */
  short: string;
  /** What each of the readers does with it. */
  leads: readonly [string, string, string];
}

const sums = ["$12,400", "$8,150", "$46,900", "$3,275", "$18,600", "$72,500", "$9,840", "$27,300"];
const ports = ["Rotterdam", "Singapore", "Hamburg", "Santos", "Oakland", "Busan", "Antwerp", "Durban"];

/** What a writer writes in its turn. An order, its payment and its shipment have the same turn. */
export function event(n: number, from: number, turn: number): Event {
  const sum = sums[turn % sums.length] ?? "";
  const port = ports[turn % ports.length] ?? "";
  const kinds = [
    { what: "Order placed", about: sum, short: `Order ${sum}`, leads: ["Invoice opened", "Low risk", "+1 order"] },
    { what: "Payment settled", about: sum, short: `Settled ${sum}`, leads: ["Invoice paid", "Cleared", `+${sum}`] },
    { what: "Shipment left", about: port, short: `Left ${port}`, leads: ["Freight billed", "Insured", "+1 shipment"] },
  ] as const;
  const kind = kinds[from];
  if (!kind) throw new Error(`there is no writer ${from}`);
  return { n, from, turn, ...kind };
}

export const SEEN = 5;
const LAST = 4_218_908;

/** The last events before anything moves, the newest first. */
export const before = Array.from({ length: SEEN }, (_, i) => event(LAST - i, (SEEN - i) % writers.length, Math.floor((SEEN - i) / writers.length)));

export const count = (n: number) => n.toLocaleString("en-US");

/** What happens to an event, one after the other, and for how many ms each step is shown. */
const steps = { written: 800, stored: 500, committed: 640, read: 800, done: 750 };
/** And what happens to the events when the server is lost: nothing. */
const loss = { lost: 1500, replaced: 1100 };
/** After so many events. */
export const EVERY = 3;

const all = { ...steps, ...loss };
export type Step = keyof typeof all;
const next: Record<Step, Step | undefined> = {
  written: "stored",
  stored: "committed",
  committed: "read",
  read: "done",
  done: undefined,
  lost: "replaced",
  replaced: undefined,
};

export const lasts = (step: Step) => all[step];
export const after = (step: Step) => next[step];
