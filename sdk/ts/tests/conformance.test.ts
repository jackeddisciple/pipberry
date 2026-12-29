import { expect, inject, test } from "vitest";
import * as sdk from "../src/index.ts";
import { ask } from "./cluster.ts";
import { run, type Vector } from "./vectors.ts";

const vectors = await ask<Vector[]>("/vectors");

test.each(vectors.filter((v) => v.steps.every((s) => s.send)))("$name", async (v) => {
  expect(await run(sdk, inject("agents"), v), v.description).toEqual([]);
});

test("there are vectors", () => {
  expect(vectors.length).toBeGreaterThanOrEqual(25);
});
