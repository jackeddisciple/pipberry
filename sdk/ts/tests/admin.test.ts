import { describe, expect, test } from "vitest";
import { createClient } from "../src/index.ts";
import { cluster, nowhere, quick } from "./cluster.ts";

test("topics and partitions, from an agent", async () => {
  const { urls } = await cluster(1);
  const client = quick(urls[0] ?? "");
  const before = Date.now() - 1000;
  const { topic, created } = await client.createTopic("orders", { partitions: 2, retentionMs: 3_600_000 });
  expect(topic).toMatchObject({ name: "orders", revision: 1n, partitions: 2, cgSize: 1, retentionMs: 3_600_000n, maxRecordBytes: 1 << 20 });
  expect([created, topic.id.length, topic.created.getTime() >= before]).toEqual([true, 26, true]);

  expect(await client.createTopic("orders", { partitions: 2, retentionMs: 3_600_000n })).toEqual({ topic, created: false });
  expect(await client.describeTopic("orders")).toEqual(topic);
  await expect(client.createTopic("orders", { partitions: 3 })).rejects.toMatchObject({ code: "topic_exists" });
  await expect(client.createTopic("bad/name", { partitions: 1 })).rejects.toMatchObject({ code: "invalid" });
  await expect(client.describeTopic("nope")).rejects.toMatchObject({ name: "PipberryError", code: "topic_not_found" });

  expect(await client.alterTopic("orders", { partitions: 4 })).toMatchObject({ changed: true, topic: { partitions: 4, revision: 2n, id: topic.id } });
  expect(await client.alterTopic("orders", { partitions: 4 })).toMatchObject({ changed: false });
  expect(await client.alterTopic("orders", { partitions: 4, ifRevision: 1n })).toMatchObject({ changed: false });
  await expect(client.alterTopic("orders", { partitions: 5, ifRevision: 1n })).rejects.toMatchObject({ code: "conflict" });
  await expect(client.alterTopic("orders", { partitions: 2 })).rejects.toMatchObject({ code: "invalid" });

  await client.createTopic("audit", { partitions: 1 });
  expect((await client.listTopics()).map((t) => [t.name, t.partitions])).toEqual([
    ["audit", 1],
    ["orders", 4],
  ]);
  expect(await client.describePartition("orders", 3)).toEqual({
    topic: "orders",
    partition: 3,
    commitGroup: "orders.g3",
    owner: "agent-a",
    epoch: 1n,
    head: 1n,
    nextOffset: 0n,
    logStart: 0n,
    sealed: false,
    state: "serving",
  });
  await expect(client.describePartition("orders", 9)).rejects.toMatchObject({ code: "topic_not_found" });
});

test("ownership moves by takeover and by handoff", async () => {
  const { urls } = await cluster(2);
  const client = quick(urls[0] ?? "");
  await client.connect();
  await client.createTopic("orders", { partitions: 1 });
  await client.describePartition("orders", 0);
  expect(await client.takeOverPartition("orders", 0, { agent: "agent-b" })).toEqual({ commitGroup: "orders.g0", owner: "agent-b", epoch: 2n });
  await expect(client.handOffPartition("orders", 0, "agent-b", { force: true })).rejects.toMatchObject({ code: "invalid" });
  expect(await client.handOffPartition("orders", 0, "agent-a", { force: true })).toEqual({ commitGroup: "orders.g0", owner: "agent-a", epoch: 2n });
  expect(await quick(urls[1] ?? "").describePartition("orders", 0)).toMatchObject({ sealed: true, successor: "agent-a" });
  await expect(client.takeOverPartition("orders", 0, { agent: "agent-z" })).rejects.toMatchObject({ code: "invalid" });
  await expect(client.takeOverPartition("nope", 0)).rejects.toMatchObject({ code: "topic_not_found" });
});

test("every agent of the cluster is known, and which of those given do not answer", async () => {
  const { urls } = await cluster(2);
  const client = quick(nowhere, { endpoints: urls.slice(0, 1) });
  await client.createTopic("orders", { partitions: 1 });
  await client.describePartition("orders", 0);
  expect(await client.agents()).toEqual([
    { id: "", cluster: "", state: "unreachable", url: nowhere, groups: [], error: expect.stringContaining("fetch failed") },
    { id: "agent-a", cluster: "real", state: "live", version: "test", mode: "multi-agent", url: urls[0], groups: ["orders.g0"] },
    { id: "agent-b", cluster: "real", state: "live", url: urls[1], groups: [] },
  ]);
});

test("a client outlives the only agent it was given", async () => {
  const { urls, kill } = await cluster(3);
  const client = quick(urls[0] ?? "");
  await client.createTopic("orders", { partitions: 1 });
  await expect.poll(async () => (await client.agents()).length).toBe(3);
  await client.connect();
  await kill("agent-a");
  expect(await client.describeTopic("orders")).toMatchObject({ name: "orders" });
});

describe("nobody there", () => {
  test("connect says so at once", async () => {
    const began = performance.now();
    await expect(createClient({ baseUrl: nowhere }).connect()).rejects.toMatchObject({ code: "unavailable", message: expect.stringMatching(/no agent answered.*127\.0\.0\.1:1/s) });
    expect(performance.now() - began).toBeLessThan(2000);
  });
  test("a call is repeated for as long as it was told to", async () => {
    let asked = 0;
    const count: typeof fetch = (...request) => {
      asked++;
      return fetch(...request);
    };
    const began = performance.now();
    await expect(quick(nowhere, { retryTimeoutMs: 300, fetch: count }).listTopics()).rejects.toMatchObject({ code: "unavailable", cause: expect.anything() });
    expect(performance.now() - began).toBeGreaterThan(250);
    expect(asked).toBeGreaterThan(5);
  });
  test("a call ends with its signal, for the reason the signal has", async () => {
    const why = new Error("the page is closed");
    const stop = new AbortController();
    setTimeout(() => stop.abort(why), 50);
    await expect(quick(nowhere).listTopics({ signal: stop.signal })).rejects.toBe(why);
    const signal = AbortSignal.abort(why);
    for (const call of [
      quick(nowhere).listTopics({ signal }),
      quick(nowhere).agents({ signal }),
      quick(nowhere).takeOverPartition("orders", 0, { signal }),
      quick(nowhere).connect({ signal }),
    ]) {
      await expect(call).rejects.toBe(why);
    }
  });
});

test("an agent that takes too long is asked again", async () => {
  const { urls } = await cluster(1);
  let asked = 0;
  const slow: typeof fetch = (url, how) =>
    ++asked <= 2 ? new Promise((_, no) => how?.signal?.addEventListener("abort", () => no(how.signal?.reason), { once: true })) : fetch(url, how);
  expect(await quick(urls[0] ?? "", { attemptTimeoutMs: 50, fetch: slow }).listTopics()).toEqual([]);
  expect(asked).toBeGreaterThan(2);
});

test("a wrong token is refused once and for all", async () => {
  const { urls } = await cluster(1, { token: "secret" });
  const began = performance.now();
  for (const token of [undefined, "wrong"]) {
    await expect(createClient({ baseUrl: urls[0] ?? "", ...(token && { token }) }).listTopics()).rejects.toMatchObject({ code: "unauthenticated" });
  }
  await expect(createClient({ baseUrl: urls[0] ?? "" }).connect()).rejects.toMatchObject({ code: "unauthenticated" });
  expect(performance.now() - began).toBeLessThan(2000);
  expect(await createClient({ baseUrl: urls[0] ?? "", token: "secret" }).listTopics()).toEqual([]);
});
