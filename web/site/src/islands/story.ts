/** What the front page plays: three agents, one log, and all that ever
 * decides between them is who creates the next record. */

export const agents = ["a", "b", "c"] as const;
export type Agent = (typeof agents)[number];

export const acts = ["commit", "lost", "takeover", "fenced"] as const;
export type Act = (typeof acts)[number];

export interface Put {
  agent: Agent;
  slot: number;
  answer: 200 | 412 | "lost";
}

export interface Scene {
  act: Act;
  /** The slot that gets its record in this scene. */
  next: number;
  /** The one who owns the log when the scene ends. */
  owner: Agent;
  before: Agent;
  gone?: Agent;
  puts: Put[];
}

export interface Entry {
  slot: number;
  kind: "append" | "epoch";
  epoch: number;
  by: Agent;
}

export const first = 44;
const firstEpoch = 7;

const mod = (n: number, m: number) => ((n % m) + m) % m;
const agent = (i: number): Agent => agents[mod(i, agents.length)] ?? "a";

export function scene(turn: number): Scene {
  const round = Math.floor(turn / acts.length);
  const act = acts[mod(turn, acts.length)] ?? "commit";
  const [old, successor, other] = [agent(round), agent(round + 1), agent(round + 2)];
  const next = first + turn;
  switch (act) {
    case "commit":
      return { act, next, owner: old, before: old, puts: [{ agent: old, slot: next, answer: 200 }] };
    case "lost":
      return { act, next, owner: old, before: old, puts: [{ agent: old, slot: next, answer: "lost" }] };
    case "takeover":
      return {
        act,
        next,
        owner: successor,
        before: old,
        gone: old,
        puts: [
          { agent: successor, slot: next, answer: 200 },
          { agent: other, slot: next, answer: 412 },
        ],
      };
    case "fenced":
      return {
        act,
        next,
        owner: successor,
        before: successor,
        puts: [
          { agent: successor, slot: next, answer: 200 },
          { agent: old, slot: next - 1, answer: 412 },
        ],
      };
  }
}

export function record(slot: number): Entry {
  const s = scene(slot - first);
  const round = Math.floor((slot - first) / acts.length);
  const taken = s.act === "takeover" || s.act === "fenced";
  return { slot, kind: s.act === "takeover" ? "epoch" : "append", epoch: firstEpoch + round + (taken ? 1 : 0), by: s.owner };
}

/** For how many ms a request is on its way to the store. */
export const way = 1250;
/** When a scene's phases start, in ms: requests leave, the store decides,
 * answers arrive, and who did not get one reads the log. */
export const phases: Record<Act, readonly number[]> = {
  commit: [0, way, 1750, 2700],
  lost: [0, way, 1950, 3500],
  takeover: [0, 700 + way, 2550, 3750],
  fenced: [0, way, 1850, 3000],
};
export const lasts: Record<Act, number> = { commit: 4800, lost: 6200, takeover: 6450, fenced: 5700 };
export const last = 3;

export interface Standing {
  role: "owner" | "standby" | "gone" | "stale";
  says: string;
}

export function standing(s: Scene, phase: number, who: Agent): Standing {
  const answered = phase >= 2;
  const put = s.puts.find((p) => p.agent === who);
  if (who === s.gone) return { role: "gone", says: "no heartbeat" };
  if (s.act === "takeover" && who === s.owner) return answered ? { role: "owner", says: "takes over" } : { role: "standby", says: "wants the log" };
  if (s.act === "takeover") return answered ? { role: "standby", says: "steps back" } : { role: "standby", says: "wants the log" };
  if (who === s.owner) {
    if (put?.answer === "lost" && phase === 2) return { role: "owner", says: "no answer, reads back" };
    if (put?.answer === "lost" && phase > 2) return { role: "owner", says: "it is in: acknowledged" };
    return { role: "owner", says: answered ? "acknowledged" : "owner" };
  }
  if (put?.answer === 412) return answered ? { role: "standby", says: "fenced" } : { role: "stale", says: "is back, writes on" };
  return { role: "standby", says: "standing by" };
}
