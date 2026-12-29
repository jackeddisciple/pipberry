import { Code, ConnectError } from "@connectrpc/connect";
import { expect, onTestFinished, test } from "vitest";
import { failure } from "../src/answers.ts";
import type { ClientOptions } from "../src/index.ts";
import { cluster, logOf, quick } from "./cluster.ts";

/** An agent with a topic, a client that may do as much as it likes, and those of ada, whose token is held to limits. */
async function held(...limits: string[]) {
  const { urls, token, held } = await cluster(1, { limits });
  const [url = ""] = urls;
  const free = quick(url, { token });
  await free.createTopic("orders", { partitions: 2 });
  return {
    free,
    ada: (options: Partial<ClientOptions> = {}) => quick(url, { token: held, ...options }),
    log: async () => (await logOf(url, "orders", 0, token)).map((r) => r.value),
  };
}

const later = (ms: number) => new Promise((done) => setTimeout(done, ms));

async function took(what: () => Promise<unknown>) {
  const start = performance.now();
  await what();
  return performance.now() - start;
}

test("clients keep to the limits of their token", async () => {
  const { ada, log } = await held("write=20KiB/s", "read=20KiB/s", "calls=200/s");
  const want = Array.from({ length: 80 }, (_, i) => `${i}`.padEnd(1000, "."));
  const producer = ada().producer("orders", { maxBatchBytes: 5 << 10 });
  const writing = await took(async () => {
    const sent = await Promise.all(want.map((value) => producer.send({ value, partition: 0 })));
    expect(sent.map((r) => Number(r.offset))).toEqual(want.map((_, i) => i));
  });
  expect(await log()).toEqual(want);
  const got: string[] = [];
  const reading = await took(async () => {
    for await (const r of ada().consumer("orders", { partition: 0, stopAtEnd: true })) got.push(r.text());
  });
  expect(got).toEqual(want);
  expect(Math.min(writing, reading)).toBeGreaterThan(1500);
});

test("a wait that is too long is an error at once, and nothing was written", async () => {
  const { ada, log } = await held("write=50B/s", "read=1B/s");
  const producer = ada().producer("orders", { retryTimeoutMs: 2000 });
  const send = (value: string) => producer.send({ value, partition: 0 });
  await send("a".repeat(234));
  const wait = await took(() => expect(send("b")).rejects.toMatchObject({ code: "over_limit", message: "ada may write 50B/s, come back in 3s" }));
  expect(wait).toBeLessThan(1000);
  await later(4000);
  await send("c");
  expect(await log()).toEqual(["a".repeat(234), "c"]);

  const slow = ada().consumer("orders", { partition: 0, stopAtEnd: true });
  expect((await slow.next()).value?.offset).toBe(0n);
  await expect(slow.next()).rejects.toMatchObject({ code: "over_limit" });
});

test("only what says when to come back is a limit", () => {
  const code = (after?: string) => failure(new ConnectError("", Code.ResourceExhausted, after ? { "Retry-After": after } : {})).code;
  expect([code("5"), code(), code("0"), code("soon")]).toEqual(["over_limit", "unavailable", "unavailable", "unavailable"]);
});

test("closing while over the limit leaves nothing in doubt", async () => {
  const { ada, log } = await held("write=50B/s");
  const producer = ada().producer("orders");
  await producer.send({ value: "a".repeat(984), partition: 0 });
  const waits = producer.send({ value: "b", partition: 0 });
  waits.catch(() => {});
  await expect(producer.close({ signal: AbortSignal.timeout(200) })).rejects.toMatchObject({ name: "TimeoutError" });
  await expect(waits).rejects.toMatchObject({ code: "closed" });
  expect(await log()).toHaveLength(1);
});

test("calls wait for their turn, if they have the time", async () => {
  const { free, ada } = await held("open=1");
  const signal = AbortSignal.timeout(2000);
  const poll = ada()
    .consumer("orders", { partition: 1, maxWaitMs: 10_000, signal })
    .next()
    .catch(() => {});
  onTestFinished(async () => void (await poll));
  await later(100);
  const commit = { group: "billing", topic: "orders", partition: 0, offset: 0, member: "m1", on: 0n };
  const hasty = ada({ retryTimeoutMs: 500 });
  await hasty.connect();
  await expect(hasty.listTopics()).rejects.toMatchObject({ code: "over_limit" });
  await expect(hasty.commitOffset(commit)).rejects.toMatchObject({ code: "over_limit" });
  expect(signal.aborted).toBe(false);
  let asked = 0;
  const counted: typeof fetch = (...request) => {
    asked++;
    return fetch(...request);
  };
  await ada({ fetch: counted }).commitOffset(commit);
  expect(asked).toBeLessThan(10);
  expect(await free.fetchOffset("billing", "orders", 0)).toMatchObject({ generation: 1n, member: "m1" });
});
