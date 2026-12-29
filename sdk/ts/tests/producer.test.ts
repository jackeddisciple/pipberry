import { once } from "node:events";
import { readFileSync } from "node:fs";
import { describe, expect, test } from "vitest";
import { Result } from "../src/gen/pipberry/v1/log_pb.ts";
import { type ClientOptions, MAX_RECORD_BYTES, partitionFor, type Sent } from "../src/index.ts";
import { cluster, logOf, nowhere, quick } from "./cluster.ts";
import { fails, front, lost, says } from "./front.ts";

/** One agent with a topic called orders, seen through a front. */
async function orders(script?: Parameters<typeof front>[0], topic: { partitions?: number; maxRecordBytes?: number } = {}, options: Omit<ClientOptions, "baseUrl"> = {}) {
  const { urls } = await cluster(1);
  const url = urls[0] ?? "";
  const seen = front(script);
  const client = quick(url, { fetch: seen.fetch, ...options });
  await client.createTopic("orders", { partitions: 1, ...topic });
  return { client, url, seen: seen.seen };
}

const unavailable = () => says({ result: Result.UNAVAILABLE });

test("every record is where its promise says, in the order it was sent", async () => {
  const { client, url } = await orders(undefined, { partitions: 3 });
  const producer = client.producer("orders", { maxBatchDelayMs: 5 });
  const all: { key: string; value: string; sent: Sent }[] = [];
  await Promise.all(
    Array.from({ length: 4 }, async (_, g) => {
      const mine = Array.from({ length: 75 }, (_, i) => ({ key: `k${(g * 75 + i) % 17}`, value: `g${g} ${i}` }));
      const sent = await Promise.all(mine.map((r) => producer.send({ ...r, headers: { g: String(g) } })));
      const last = new Map<number, bigint>();
      for (const [i, s] of sent.entries()) {
        expect(s.offset).toBeGreaterThan(last.get(s.partition) ?? -1n);
        last.set(s.partition, s.offset);
        all.push({ ...(mine[i] ?? { key: "", value: "" }), sent: s });
      }
    }),
  );
  await producer.close();
  const logs = await Promise.all([0, 1, 2].map((p) => logOf(url, "orders", p)));
  expect(logs.map((l) => l.length).reduce((a, b) => a + b)).toBe(300);
  for (const { key, value, sent } of all) {
    expect(sent.partition).toBe(partitionFor(key, 3));
    expect(logs[sent.partition]?.[Number(sent.offset)]).toEqual({ offset: sent.offset, key, value, headers: [`g=${value[1]}`] });
  }
});

describe("batches", () => {
  test("take what is sent within the delay", async () => {
    const { client, seen } = await orders();
    const producer = client.producer("orders", { maxBatchDelayMs: 50 });
    const sent = await Promise.all(Array.from({ length: 200 }, (_, i) => producer.send({ value: `${i}` })));
    expect(sent.map((s) => s.offset)).toEqual(Array.from({ length: 200 }, (_, i) => BigInt(i)));
    expect(seen.length).toBeLessThanOrEqual(3);
  });
  test("leave at once when they are full", async () => {
    const { client, seen } = await orders();
    const producer = client.producer("orders", { maxBatchBytes: 64, maxBatchDelayMs: 3_600_000 });
    await producer.send({ value: "x".repeat(100) });
    expect(seen).toHaveLength(1);
  });
  test("stay within what an agent takes", async () => {
    const { client, seen } = await orders((s) => says({ result: Result.COMMITTED, lastOffset: BigInt(s.req.records.length - 1) }));
    const producer = client.producer("orders", { maxBatchBytes: 64 << 20, maxBatchDelayMs: 3_600_000 });
    const value = new Uint8Array(1 << 20);
    const sent = Array.from({ length: 20 }, () => producer.send({ value }));
    await producer.close();
    await Promise.all(sent);
    expect(seen.map((s) => s.req.records.length)).toEqual([7, 7, 6]);
  });
});

test("a lost reply is followed by the same bytes, whatever became of the buffer since", async () => {
  const { client, url, seen } = await orders(async (_, n, forward) => {
    const answer = await forward();
    if (n > 0) return answer;
    value.fill(0);
    return lost();
  });
  const producer = client.producer("orders");
  const value = Buffer.from("one");
  const sent = [producer.send({ key: "a", value }), producer.send({ value: "two" })];
  value.set([79]);
  expect(await Promise.all(sent)).toEqual([
    { partition: 0, offset: 0n },
    { partition: 0, offset: 1n },
  ]);
  expect(seen).toHaveLength(2);
  expect(seen[1]?.bytes).toEqual(seen[0]?.bytes);
  expect(await logOf(url, "orders", 0)).toMatchObject([
    { key: "a", value: "one" },
    { key: undefined, value: "two" },
  ]);
  await producer.send({ value: "three" });
  expect(seen.map((s) => s.req.sequence)).toEqual([0n, 0n, 1n]);
});

test("unavailable and unknown are asked again, and what was written once stays once", async () => {
  const { client, url, seen } = await orders(async (_, n, forward) => {
    if (n === 0) return unavailable();
    const answer = await forward();
    return n === 1 ? says({ result: Result.UNKNOWN_RESULT }) : answer;
  });
  expect(await client.producer("orders").send({ value: "x" })).toEqual({ partition: 0, offset: 0n });
  expect(seen).toHaveLength(3);
  expect(await logOf(url, "orders", 0)).toHaveLength(1);
});

test("an answer that takes too long is not waited for", async () => {
  const { client, url, seen } = await orders((_, n, forward) => (n === 0 ? forward().then(() => new Promise(() => {})) : forward()), {}, { attemptTimeoutMs: 200 });
  expect(await client.producer("orders").send({ value: "x" })).toEqual({ partition: 0, offset: 0n });
  expect(seen).toHaveLength(2);
  expect(await logOf(url, "orders", 0)).toHaveLength(1);
});

describe("not the owner", () => {
  test("the client goes to the one that is, and stays there", async () => {
    const { urls } = await cluster(2);
    await quick(urls[0] ?? "").createTopic("orders", { partitions: 1 });
    await quick(urls[0] ?? "").describePartition("orders", 0);
    const { fetch, seen } = front();
    const producer = quick(urls[1] ?? "", { fetch }).producer("orders");
    for (let i = 0n; i < 3n; i++) expect(await producer.send({ value: "x" })).toEqual({ partition: 0, offset: i });
    expect(seen.map((s) => urls.indexOf(s.url.replace(/\/pipberry.*/, "")))).toEqual([1, 0, 0, 0]);
  });
  test("without a hint the next address is tried", async () => {
    const { urls } = await cluster(1);
    const { fetch, seen } = front((s, _, forward) => (s.url.startsWith(urls[0] ?? "") ? forward() : says({ result: Result.NOT_OWNER }, "agent-z")));
    await quick(urls[0] ?? "").createTopic("orders", { partitions: 1 });
    const client = quick("http://127.0.0.2:1", { endpoints: urls, fetch });
    expect(await client.producer("orders").send({ value: "x" })).toEqual({ partition: 0, offset: 0n });
    expect(seen).toHaveLength(2);
  });
});

describe("a sequence that is refused", () => {
  test("breaks its partition and no other", async () => {
    const { client, seen } = await orders((s, _, forward) => (s.req.partition === 0 ? says({ result: Result.OUT_OF_ORDER_SEQUENCE, reason: "expected 3" }) : forward()), {
      partitions: 2,
    });
    const producer = client.producer("orders");
    await expect(producer.send({ value: "x", partition: 0 })).rejects.toMatchObject({ code: "out_of_order_sequence", message: expect.stringContaining("expected 3") });
    const before = seen.length;
    await expect(producer.send({ value: "y", partition: 0 })).rejects.toMatchObject({ code: "not_sent", cause: { code: "out_of_order_sequence" } });
    expect(seen).toHaveLength(before);
    expect(await producer.send({ value: "z", partition: 1 })).toEqual({ partition: 1, offset: 0n });
  });
  test.each([
    ["unknown producer", [Result.UNKNOWN_PRODUCER], "unknown_producer", undefined],
    ["out of order after an unknown result", [Result.UNKNOWN_RESULT, Result.OUT_OF_ORDER_SEQUENCE], "unknown_result", "out_of_order_sequence"],
    ["unknown producer after unavailable", [Result.UNAVAILABLE, Result.UNKNOWN_PRODUCER], "unknown_result", "unknown_producer"],
  ])("%s", async (_, answers, code, cause) => {
    const { client } = await orders((_, n) => says({ result: answers[Math.min(n, answers.length - 1)] ?? 0, reason: "scripted" }));
    const failed = await client
      .producer("orders")
      .send({ value: "x" })
      .catch((e) => e);
    expect([failed.code, failed.cause?.code]).toEqual([code, cause]);
  });
});

test("a batch that is refused leaves its sequence to the next", async () => {
  const { client, seen } = await orders(undefined, { maxRecordBytes: 1024 });
  const producer = client.producer("orders");
  await expect(producer.send({ value: "x".repeat(2048) })).rejects.toMatchObject({ code: "invalid" });
  expect(await producer.send({ value: "ok" })).toEqual({ partition: 0, offset: 0n });
  expect(seen.map((s) => s.req.sequence)).toEqual([0n, 0n]);
});

describe("a refusal after an attempt nobody knows the outcome of", () => {
  test.each([
    ["unknown result", () => says({ result: Result.UNKNOWN_RESULT }), () => says({ result: Result.INVALID_REQUEST, reason: "too large" }), "invalid"],
    ["unavailable", unavailable, () => says({ result: Result.TOPIC_NOT_FOUND }), "topic_not_found"],
    ["a lost reply", lost, () => fails(401, "unauthenticated"), "unauthenticated"],
    ["a proxy without an agent", () => new Response("bad gateway", { status: 502 }), () => fails(403, "permission_denied"), "permission_denied"],
    ["an agent out of time", () => fails(504, "deadline_exceeded"), () => fails(400, "invalid_argument"), "invalid"],
  ])("%s", async (_, first, then, cause) => {
    const { client, seen } = await orders((_, n) => (n === 0 ? first() : then()));
    const producer = client.producer("orders");
    await expect(producer.send({ value: "x" })).rejects.toMatchObject({ code: "unknown_result", cause: { code: cause } });
    await expect(producer.send({ value: "y" })).rejects.toMatchObject({ code: "not_sent" });
    expect(seen).toHaveLength(2);
  });
});

test.each([
  ["a duplicate whose offsets are forgotten", { result: Result.DUPLICATE, outOfWindow: true }],
  ["offsets for another number of records", { result: Result.COMMITTED, firstOffset: 4n, lastOffset: 5n }],
  ["offsets that run backwards", { result: Result.COMMITTED, firstOffset: 5n, lastOffset: 4n }],
])("%s: written, but nobody knows where", async (_, answer) => {
  const { client, seen } = await orders((_, n) => says(n === 0 ? answer : { result: Result.COMMITTED, firstOffset: 9n, lastOffset: 9n }));
  const producer = client.producer("orders");
  await expect(producer.send({ value: "x" })).rejects.toMatchObject({ code: "unknown_result" });
  expect(await producer.send({ value: "y" })).toEqual({ partition: 0, offset: 9n });
  expect(seen.map((s) => s.req.sequence)).toEqual([0n, 1n]);
});

test("an answer from the future breaks the partition", async () => {
  const { client } = await orders(() => says({ result: 99 as Result }));
  const producer = client.producer("orders");
  await expect(producer.send({ value: "x" })).rejects.toMatchObject({ code: "unknown_result", message: expect.stringContaining("99") });
  await expect(producer.send({ value: "y" })).rejects.toMatchObject({ code: "not_sent" });
});

test("when retries end only the batch on its way is in doubt", async () => {
  const { client, seen } = await orders(unavailable);
  const producer = client.producer("orders", { retryTimeoutMs: 200, maxBatchDelayMs: 0 });
  const first = producer.send({ value: "a" });
  await expect.poll(() => seen.length).toBeGreaterThan(0);
  const queued = producer.send({ value: "b" });
  const outcomes = await Promise.allSettled([first, queued]);
  expect(outcomes).toMatchObject([{ reason: { code: "unknown_result", message: expect.stringContaining("200 ms") } }, { reason: { code: "not_sent" } }]);
  await expect(producer.send({ value: "c" })).rejects.toMatchObject({ code: "not_sent" });
  expect(seen.length).toBeGreaterThan(2);
  for (const { bytes } of seen) expect(bytes).toEqual(seen[0]?.bytes);
});

describe("close", () => {
  test("sends what is queued, then takes no more", async () => {
    const { client, url } = await orders();
    const producer = client.producer("orders", { maxBatchDelayMs: 3_600_000 });
    const sent = producer.send({ value: "x" });
    await producer.close();
    expect(await logOf(url, "orders", 0)).toHaveLength(1);
    expect(await sent).toEqual({ partition: 0, offset: 0n });
    await expect(producer.send({ value: "y" })).rejects.toMatchObject({ code: "closed" });
    await producer.flush();
    await producer.close();
  });
  test("with a signal ends the retries, and says which record is in doubt", async () => {
    const { client, seen } = await orders(unavailable);
    const producer = client.producer("orders", { retryTimeoutMs: 3_600_000, maxBatchDelayMs: 0 });
    const first = producer.send({ value: "a" });
    await expect.poll(() => seen.length).toBeGreaterThan(0);
    const queued = producer.send({ value: "b" });
    const why = new Error("shutting down");
    const stop = new AbortController();
    setTimeout(() => stop.abort(why), 50);
    await expect(producer.close({ signal: stop.signal })).rejects.toBe(why);
    expect(await Promise.allSettled([first, queued])).toMatchObject([{ reason: { code: "unknown_result" } }, { reason: { code: "closed" } }]);
  });
  test("with a signal ends a request that hangs", async () => {
    const { client, seen } = await orders((_, __, forward) => forward().then(() => new Promise(() => {})));
    const producer = client.producer("orders", { maxBatchDelayMs: 0 });
    const sent = producer.send({ value: "a" });
    await expect.poll(() => seen.length).toBe(1);
    await expect(producer.close({ signal: AbortSignal.timeout(20) })).rejects.toMatchObject({ name: "TimeoutError" });
    await expect(sent).rejects.toMatchObject({ code: "unknown_result" });
  });
  test("with a signal that has ended already sends nothing", async () => {
    const { client, seen } = await orders();
    const producer = client.producer("orders", { maxBatchDelayMs: 3_600_000 });
    const sent = producer.send({ value: "a", partition: 0 });
    await expect(producer.close({ signal: AbortSignal.abort(new Error("too late")) })).rejects.toThrow("too late");
    await expect(sent).rejects.toMatchObject({ code: "closed" });
    expect(seen).toHaveLength(0);
  });
  test("with a signal leaves no record behind, not even one that waits for its batch", async () => {
    const producer = quick(nowhere).producer("orders", { maxBatchDelayMs: 3_600_000 });
    const failed: unknown[] = [];
    for (const record of [
      { value: "a", partition: 0 },
      { value: "b", key: "k" },
      { value: "c", partition: 0 },
    ])
      producer.send(record).catch((e) => failed.push(e.code));
    await producer.close({ signal: AbortSignal.timeout(50) }).catch((e) => failed.push(e.name));
    expect(failed).toEqual(["closed", "closed", "closed", "TimeoutError"]);
  });
  test("with a signal gives up on a topic nobody answers for", async () => {
    const producer = quick(nowhere).producer("orders");
    const sent = producer.send({ value: "a" });
    await expect(producer.close({ signal: AbortSignal.timeout(50) })).rejects.toMatchObject({ name: "TimeoutError" });
    await expect(sent).rejects.toMatchObject({ code: "closed" });
  });
});

describe("flush", () => {
  test("waits for what was sent before it, and fails with the first record that did", async () => {
    const { client } = await orders((s, _, forward) => (s.req.partition === 0 ? says({ result: Result.INVALID_REQUEST, reason: "no" }) : forward()), { partitions: 2 });
    const producer = client.producer("orders", { maxBatchDelayMs: 3_600_000 });
    void producer.send({ value: "x", partition: 1 });
    void producer.send({ value: "y", partition: 0 });
    await expect(producer.flush()).rejects.toMatchObject({ code: "invalid" });
    await producer.flush();
  });
  test("waits for records whose partition is not known yet", async () => {
    const { client, url } = await orders();
    const producer = client.producer("orders", { maxBatchDelayMs: 3_600_000 });
    void producer.send({ value: "x" });
    await producer.flush();
    expect(await logOf(url, "orders", 0)).toHaveLength(1);
  });
  test("ends with its signal, and the records go on", async () => {
    let answer = () => {};
    const { client } = await orders((_, __, forward) => new Promise<void>((ok) => (answer = ok)).then(forward));
    const producer = client.producer("orders", { maxBatchDelayMs: 0 });
    const sent = producer.send({ value: "x" });
    await expect(producer.flush({ signal: AbortSignal.timeout(50) })).rejects.toMatchObject({ name: "TimeoutError" });
    answer();
    expect(await sent).toEqual({ partition: 0, offset: 0n });
  });
});

test("a failure nobody looks at does not go unnoticed", async () => {
  const { client } = await orders(() => says({ result: Result.INVALID_REQUEST }));
  const theirs = process.listeners("unhandledRejection");
  process.removeAllListeners("unhandledRejection");
  try {
    const heard = once(process, "unhandledRejection", { signal: AbortSignal.timeout(5000) });
    void client.producer("orders").send({ value: "x" });
    expect((await heard)[0]).toMatchObject({ code: "invalid" });
  } finally {
    for (const l of theirs) process.on("unhandledRejection", l);
  }
});

test("a batch leaves its delay after the first record, however many follow", async () => {
  const { client, seen } = await orders();
  const producer = client.producer("orders", { maxBatchDelayMs: 100 });
  await producer.send({ value: "the partitions are counted now" });
  const sent = [];
  for (let i = 0; seen.length < 2 && i < 200; i++) {
    sent.push(producer.send({ value: `${i}` }));
    await new Promise((ok) => setTimeout(ok, 5));
  }
  expect(seen).toHaveLength(2);
  await Promise.all(sent);
});

test("a topic or partition that is not there", async () => {
  const { client } = await orders();
  await expect(client.producer("nope").send({ value: "x" })).rejects.toMatchObject({ code: "topic_not_found" });
  await expect(client.producer("orders").send({ value: "x", partition: 5 })).rejects.toMatchObject({ code: "topic_not_found" });
});

describe("a record", () => {
  test("too large for any topic fails at once and costs nothing, one byte less is sent", async () => {
    const { client, seen } = await orders(undefined, { maxRecordBytes: MAX_RECORD_BYTES });
    const producer = client.producer("orders");
    const record = { key: "key", headers: { k: "v" } };
    const most = MAX_RECORD_BYTES - 16 - 3 - 6;
    await expect(producer.send({ ...record, value: new Uint8Array(most + 1) })).rejects.toMatchObject({ code: "invalid" });
    expect(seen).toHaveLength(0);
    expect(await producer.send({ ...record, value: new Uint8Array(most) })).toEqual({ partition: 0, offset: 0n });
    expect(seen.map((s) => s.req.sequence)).toEqual([0n]);
  });
  test("may be text or bytes of any kind, with no key, an empty one, and a header twice", async () => {
    const { client, url } = await orders();
    const producer = client.producer("orders");
    const bytes = new Uint8Array([0, 104, 105, 0]);
    void producer.send({ value: "caffè" });
    void producer.send({ value: bytes.subarray(1, 3), key: "" });
    void producer.send({ value: new DataView(bytes.buffer, 1, 2) as unknown as Uint8Array, key: null });
    void producer.send({
      value: "",
      key: bytes.subarray(1, 3),
      headers: [
        ["a", "1"],
        ["a", bytes.subarray(1, 2)],
      ],
    });
    await producer.flush();
    expect(await logOf(url, "orders", 0)).toEqual([
      { offset: 0n, key: undefined, value: "caffè", headers: [] },
      { offset: 1n, key: "", value: "hi", headers: [] },
      { offset: 2n, key: undefined, value: "hi", headers: [] },
      { offset: 3n, key: "hi", value: "", headers: ["a=1", "a=h"] },
    ]);
  });
  test.each([
    ["no value", {}],
    ["a value that is an object", { value: { id: 1 } }],
    ["a key that is a number", { key: 7, value: "x" }],
    ["a header that is a number", { value: "x", headers: { tries: 3 } }],
    ["a header without a name", { value: "x", headers: [[undefined, "x"]] }],
    ["a partition below zero", { value: "x", partition: -1 }],
    ["half a partition", { value: "x", partition: 0.5 }],
  ])("is refused with %s", async (_, record) => {
    await expect(
      quick(nowhere)
        .producer("orders")
        .send(record as never),
    ).rejects.toMatchObject({ code: "invalid" });
  });
});

test("the order of calls is the order of records, also before the partitions are counted", async () => {
  const { client, url } = await orders(undefined, { partitions: 2 });
  const producer = client.producer("orders");
  const key = ["a", "b", "c", "d"].find((k) => partitionFor(k, 2) === 1) ?? "";
  void producer.send({ value: "0", partition: 1 });
  void producer.send({ value: "1", key });
  void producer.send({ value: "2", partition: 1 });
  void producer.send({ value: "3", key });
  await producer.flush();
  void producer.send({ value: "4", partition: 1 });
  await producer.close();
  expect((await logOf(url, "orders", 1)).map((r) => r.value)).toEqual(["0", "1", "2", "3", "4"]);
});

test("records without a key take turns", async () => {
  const { client } = await orders(undefined, { partitions: 3 });
  const producer = client.producer("orders");
  const sent = await Promise.all(Array.from({ length: 6 }, (_, i) => producer.send({ value: `${i}` })));
  expect(sent.map((s) => s.partition)).toEqual([0, 1, 2, 0, 1, 2]);
});

test("a key goes where every SDK sends it", () => {
  const keys: { key_hex: string; partition_of: Record<string, number> }[] = JSON.parse(readFileSync(new URL("../../conformance/keys.json", import.meta.url), "utf8"));
  expect(keys.length).toBeGreaterThan(5);
  for (const { key_hex, partition_of } of keys) {
    const key = Buffer.from(key_hex, "hex");
    for (const [n, partition] of Object.entries(partition_of)) expect(partitionFor(key, Number(n)), `${key_hex} of ${n}`).toBe(partition);
  }
  expect(partitionFor("ключ", 4096)).toBe(2529);
});

test("every producer has an ID of its own, a UUIDv7", () => {
  const before = Date.now();
  const [a = "", b = ""] = [0, 1].map(() => quick(nowhere).producer("orders").id);
  expect(a).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  expect(a).not.toBe(b);
  const ms = Number.parseInt(a.replace("-", "").slice(0, 12), 16);
  expect(ms).toBeGreaterThanOrEqual(before);
  expect(ms).toBeLessThanOrEqual(Date.now());
});

test("owners die while the store is in trouble, and every record is there once, in order", async () => {
  const { urls, kill, start } = await cluster(3, { faults: true });
  const client = quick(urls[0] ?? "", { attemptTimeoutMs: 2000 });
  await client.connect();
  await client.createTopic("orders", { partitions: 2 });
  const producer = client.producer("orders", { maxBatchDelayMs: 1, maxBatchBytes: 200 });
  const sent: Promise<Sent>[] = [];
  const send = async (n: number) => {
    for (let i = 0; i < n; i++) {
      sent.push(producer.send({ value: `${sent.length}` }));
      await new Promise((ok) => setTimeout(ok, 2));
    }
  };
  await send(100);
  for (let round = 0; round < 2; round++) {
    const { owner } = await client.describePartition("orders", 0);
    await kill(owner);
    await send(100);
    await start(owner);
    await send(50);
  }
  await producer.close();
  const where = await Promise.all(sent);
  const [live] = (await client.agents()).filter((a) => a.state === "live");
  for (const p of [0, 1]) {
    const log = await logOf(live?.url ?? "", "orders", p);
    const mine = where.flatMap((s, i) => (s.partition === p ? [{ offset: s.offset, value: `${i}` }] : []));
    expect(log.map(({ offset, value }) => ({ offset, value }))).toEqual(mine);
  }
});
