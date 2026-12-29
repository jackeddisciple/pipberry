import { describe, expect, test } from "vitest";
import { acts, agents, first, last, phases, record, scene, standing, way } from "../src/islands/story.ts";

const turns = Array.from({ length: 60 }, (_, i) => i);

describe("the story keeps the protocol's rules", () => {
  test("each record is created once, by one agent, in order", () => {
    const made = turns.flatMap((t) =>
      scene(t)
        .puts.filter((p) => p.answer !== 412)
        .map((p) => p.slot),
    );
    expect(made).toEqual(turns.map((t) => first + t));
  });

  test("a slot that is taken refuses everybody else", () => {
    for (const t of turns) {
      const s = scene(t);
      for (const p of s.puts.filter((p) => p.answer === 412)) {
        const taken = p.slot < s.next || s.puts.some((q) => q.slot === p.slot && q.agent !== p.agent && q.answer === 200);
        expect(taken).toBe(true);
      }
    }
  });

  test("only a takeover changes the epoch, by one, and with it the owner", () => {
    for (const t of turns.slice(1)) {
      const [before, now] = [record(first + t - 1), record(first + t)];
      const took = scene(t).act === "takeover";
      expect(now.epoch - before.epoch).toBe(took ? 1 : 0);
      expect(now.kind).toBe(took ? "epoch" : "append");
      expect(now.by === before.by).toBe(!took);
    }
  });

  test("records before the first scene follow the same rules", () => {
    for (let g = first - 12; g < first; g++) expect(record(g + 1).epoch - record(g).epoch).toBe(record(g + 1).kind === "epoch" ? 1 : 0);
  });

  test("an agent that is gone sends nothing", () => {
    for (const t of turns) {
      const s = scene(t);
      expect(s.puts.some((p) => p.agent === s.gone)).toBe(false);
    }
  });
});

describe("who an agent is", () => {
  test("never two owners, and always one when a scene ends", () => {
    for (const t of turns)
      for (let p = 0; p <= last; p++) {
        const owners = agents.filter((a) => standing(scene(t), p, a).role === "owner");
        expect(owners.length).toBeLessThanOrEqual(1);
        if (p === last) expect(owners).toHaveLength(1);
      }
  });
});

test("every act has a time for each of its phases", () => {
  for (const act of acts) {
    expect(phases[act]).toHaveLength(last + 1);
    expect([...phases[act]]).toEqual([...phases[act]].sort((a, b) => a - b));
    expect(phases[act][1]).toBeGreaterThanOrEqual(way);
  }
});
