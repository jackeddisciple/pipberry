import { create, type MessageInitShape, toBinary } from "@bufbuild/protobuf";
import { describe, expect, test } from "vitest";
import { DescribePartitionResponseSchema } from "../src/gen/pipberry/v1/log_pb.ts";
import { createClient } from "../src/index.ts";
import { cluster, logOf, nowhere, quick } from "./cluster.ts";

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

test("ownership moves by takeover and by handoff, under one producer", async () => {
  const { urls } = await cluster(2);
  const client = quick(urls[0] ?? "");
  await client.connect();
  // Its group belongs to agent-a by hash. One that did not would soon move again by itself.
  await client.createTopic("payments", { partitions: 1 });
  const producer = client.producer("payments", { maxBatchDelayMs: 1 });
  const send = (from: number) => Promise.all(Array.from({ length: 10 }, (_, i) => producer.send({ value: `${from + i}` })));
  await send(0);
  expect(await client.takeOverPartition("payments", 0, { agent: "agent-b" })).toEqual({ commitGroup: "payments.g0", owner: "agent-b", epoch: 2n });
  await send(10);
  await expect(client.handOffPartition("payments", 0, "agent-b", { force: true })).rejects.toMatchObject({ code: "invalid" });
  expect(await client.handOffPartition("payments", 0, "agent-a", { force: true })).toEqual({ commitGroup: "payments.g0", owner: "agent-a", epoch: 2n });
  await send(20);
  expect(await client.describePartition("payments", 0)).toMatchObject({ owner: "agent-a", epoch: 3n, sealed: false, nextOffset: 30n });
  expect((await logOf(urls[0] ?? "", "payments", 0)).map((r) => r.value)).toEqual(Array.from({ length: 30 }, (_, i) => `${i}`));
  await expect(client.takeOverPartition("payments", 0, { agent: "agent-z" })).rejects.toMatchObject({ code: "invalid" });
  await expect(client.takeOverPartition("nope", 0)).rejects.toMatchObject({ code: "topic_not_found" });
});

test("a partition that is sealed, and one that is in trouble", async () => {
  const says =
    (p: MessageInitShape<typeof DescribePartitionResponseSchema>): typeof fetch =>
    async () =>
      new Response(toBinary(DescribePartitionResponseSchema, create(DescribePartitionResponseSchema, p)), { headers: { "Content-Type": "application/proto" } });
  const sealed = quick(nowhere, { fetch: says({ sealed: true, successor: "agent-b", checkpointGeneration: 7n, state: "sealed" }) });
  expect(await sealed.describePartition("orders", 0)).toMatchObject({ sealed: true, successor: "agent-b", checkpoint: 7n, state: "sealed" });
  const halted = quick(nowhere, { fetch: says({ state: "halted", reason: "no reply" }) });
  const { successor, checkpoint, ...rest } = await halted.describePartition("orders", 0);
  expect([successor, checkpoint, rest]).toEqual([undefined, undefined, expect.objectContaining({ sealed: false, state: "halted", reason: "no reply" })]);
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
  expect(await client.agents()).toMatchObject([
    { id: "", state: "unreachable", url: urls[0] },
    { id: "agent-a" },
    { id: "agent-b", state: "live", version: "test" },
    { id: "agent-c", state: "live", version: "test" },
  ]);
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
