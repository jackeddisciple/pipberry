import { describe, expect, test } from "vitest";
import { events, left } from "../films/timing.ts";
import { cast, chapters, printed, script, shrunk } from "../src/demo.ts";

const literally = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

describe("the recording", () => {
  const { text, lasts } = printed(cast);

  test("takes less than three minutes and ends well", () => {
    expect(lasts).toBeLessThan(180);
    expect(cast.trim()).toMatch(/"x", "0"\]$/);
  });

  test("shows all that its script says and runs, in this order", () => {
    const steps = [...script.matchAll(/^(?:say '(?<says>.+)'|(?:run|fails) \d+ (?<quote>['"])(?<runs>.+)\k<quote>)$/gm)].map((m) => m.groups ?? {});
    expect(steps.length).toBeGreaterThan(20);
    let from = 0;
    for (const { says, runs = "" } of steps) {
      const line = says ? `# ${literally(says)}` : `\\$ ${literally(runs).replace(/\\\$(bundle|small)/g, "\\S+")}`;
      const found = new RegExp(`${line}\\r\\n`, "g");
      found.lastIndex = from;
      expect(found.exec(text), says ?? runs).not.toBeNull();
      from = found.lastIndex;
    }
  });

  test("has a chapter for each part, one after the other", () => {
    const at = chapters(cast, script).map((c) => c.at);
    expect(at).toHaveLength(9);
    expect(at).toEqual([...at].sort((a, b) => a - b));
    expect(at.at(-1)).toBeLessThan(lasts);
  });

  test("is of the run that the film shows", () => {
    expect(shrunk(cast)[0]).toEqual({ name: "events", before: `${events}`, after: `${left}` });
  });
});
