import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { describe, expect, test } from "vitest";
import { CommitOffsetResponseSchema, type FetchRequest, FetchRequestSchema, ReadMode, Result } from "../src/gen/pipberry/v1/log_pb.ts";
import { type Client, type ClientOptions, type Consumer, OffsetConflictError } from "../src/index.ts";
import { cluster, nowhere, quick } from "./cluster.ts";
import { lossy, scripted } from "./front.ts";

/** One agent with a topic called orders that holds so many records in partition 0. */
async function orders(records: number, options: Omit<ClientOptions, "baseUrl"> = {}) {
  const { urls, ...rest } = await cluster(1);
  const client = quick(urls[0] ?? "", options);
  await client.createTopic("orders", { partitions: 2 });
  await fill(client, records);
  return { client, url: urls[0] ?? "", ...rest };
}

async function fill(client: Client, records: number, from = 0) {
  const producer = client.producer("orders");
  for (let i = from; i < from + records; i++) void producer.send({ key: `k${i}`, value: `v${i}`, headers: { i: `${i}` }, partition: 0 });
  await producer.close();
}

/** The next records of a consumer, fewer if it ends. */
async function take(consumer: Consumer, n = Number.POSITIVE_INFINITY) {
  const got = [];
  while (got.length < n) {
    const { done, value } = await consumer.next();
    if (done) break;
    got.push(value);
  }
  return got;
}

const count = (from: number, to: number) => Array.from({ length: to - from }, (_, i) => BigInt(from + i));

describe("reading", () => {
  test.each([{}, { fresh: true }, { maxBytes: 1 }, { from: 0 }, { from: 0n }, { from: "beginning" }] as const)("to the end with %o", async (how) => {
    const before = Date.now() - 1000;
    const { client } = await orders(50);
    const consumer = client.consumer("orders", { partition: 0, stopAtEnd: true, ...how });
    const got = [];
    for await (const r of consumer) got.push(r);
    expect(got.map((r) => r.offset)).toEqual(count(0, 50));
    expect(got.map((r) => r.text())).toEqual(Array.from({ length: 50 }, (_, i) => `v${i}`));
    const [first] = got;
    expect([first?.partition, first?.key, first?.headers]).toEqual([0, new TextEncoder().encode("k0"), [["i", new TextEncoder().encode("0")]]]);
    expect(first?.timestamp.getTime()).toBeGreaterThan(before);
    expect([consumer.offset, consumer.highWatermark, consumer.logStart, consumer.skipped]).toEqual([50n, 50n, 0n, 0n]);
    await fill(client, 1, 50);
    expect(await consumer.next()).toEqual({ done: true, value: undefined });
  });
  test("an empty partition, and from an offset", async () => {
    const { client } = await orders(50);
    expect(await take(client.consumer("orders", { partition: 1, stopAtEnd: true }))).toEqual([]);
    expect((await take(client.consumer("orders", { partition: 0, from: 45, stopAtEnd: true }))).map((r) => r.offset)).toEqual(count(45, 50));
  });
  test("what is new, from the end", async () => {
    const { client } = await orders(5);
    const consumer = client.consumer("orders", { partition: 0, from: "end", maxWaitMs: 100 });
    const got = take(consumer, 3);
    await expect.poll(() => consumer.offset).toBe(5n);
    await new Promise((ok) => setTimeout(ok, 150));
    await fill(client, 3, 5);
    expect((await got).map((r) => r.offset)).toEqual(count(5, 8));
  });
  test("an offset that is not there yet is waited for", async () => {
    const { client } = await orders(3);
    const next = client.consumer("orders", { partition: 0, from: 5, maxWaitMs: 50 }).next();
    await new Promise((ok) => setTimeout(ok, 100));
    await fill(client, 4, 3);
    expect((await next).value?.offset).toBe(5n);
    expect(await take(client.consumer("orders", { partition: 0, from: 9, stopAtEnd: true }))).toEqual([]);
  });
  test("goes on where a loop was left", async () => {
    const { client } = await orders(10);
    const consumer = client.consumer("orders", { partition: 0, stopAtEnd: true });
    for await (const r of consumer) if (r.offset === 3n) break;
    expect(consumer.offset).toBe(4n);
    expect((await take(consumer)).map((r) => r.offset)).toEqual(count(4, 10));
  });
  test("calls that do not wait for each other get the records in their order", async () => {
    const { client } = await orders(7);
    const consumer = client.consumer("orders", { partition: 0, stopAtEnd: true, maxBytes: 1 });
    const got = await Promise.all(Array.from({ length: 9 }, () => consumer.next()));
    expect(got.map((r) => r.value?.offset)).toEqual([...count(0, 7), undefined, undefined]);
  });
  test("asks for what it was told to", async () => {
    const asked: FetchRequest[] = [];
    const spy = scripted("Fetch", (body) => void asked.push(fromBinary(FetchRequestSchema, body)));
    const { client } = await orders(3, { fetch: spy });
    await client.consumer("orders", { partition: 0 }).next();
    await client.consumer("orders", { partition: 0, from: 2n, fresh: true, maxBytes: 77, maxWaitMs: 9 }).next();
    await client.consumer("orders", { partition: 0, stopAtEnd: true, maxWaitMs: 9 }).next();
    expect(asked).toMatchObject([
      { topic: "orders", partition: 0, offset: 0n, mode: ReadMode.CACHED, maxBytes: 0, maxWaitMs: 5000 },
      { offset: 2n, mode: ReadMode.FRESH, maxBytes: 77, maxWaitMs: 9 },
      { mode: ReadMode.CACHED, maxWaitMs: 0 },
    ]);
  });
  test("a value as text and as JSON, a record without a key", async () => {
    const { client } = await orders(0);
    await client.producer("orders").send({ value: JSON.stringify({ id: 42, city: "Zürich" }), partition: 0 });
    const [r] = await take(client.consumer("orders", { partition: 0 }), 1);
    expect([r?.json(), r?.text(), r?.key]).toEqual([{ id: 42, city: "Zürich" }, '{"id":42,"city":"Zürich"}', undefined]);
  });
});

describe("a consumer that cannot go on", () => {
  test.each([
    ["no topic", "nope", { partition: 0 }, "topic_not_found"],
    ["no partition", "orders", { partition: 7 }, "topic_not_found"],
    ["no name for a topic", "bad/topic", { partition: 0 }, "invalid"],
    ["half an offset", "orders", { partition: 0, from: 0.5 }, "invalid"],
    ["an offset below zero", "orders", { partition: 0, from: -1n }, "invalid"],
    ["a partition below zero", "orders", { partition: -1 }, "invalid"],
  ])("%s", async (_, topic, how, code) => {
    const { client } = await orders(10);
    await expect((async () => client.consumer(topic, how).next())()).rejects.toMatchObject({ code });
  });
  test("tries again when it is asked again", async () => {
    const { client } = await orders(0);
    const consumer = client.consumer("late", { partition: 0, stopAtEnd: true });
    await expect(consumer.next()).rejects.toMatchObject({ code: "topic_not_found" });
    await client.createTopic("late", { partitions: 1 });
    expect(await consumer.next()).toMatchObject({ done: true });
  });
  test("ends with its signal, even if it has more records at hand", async () => {
    const { client } = await orders(10);
    const why = new Error("enough");
    const stop = new AbortController();
    const waits = client.consumer("orders", { partition: 1, signal: stop.signal }).next();
    const has = client.consumer("orders", { partition: 0, signal: stop.signal });
    await has.next();
    stop.abort(why);
    await expect(waits).rejects.toBe(why);
    await expect(has.next()).rejects.toBe(why);
  });
  test("a wrong token", async () => {
    const { urls } = await cluster(1, { token: "secret" });
    await expect(
      quick(urls[0] ?? "", { token: "wrong" })
        .consumer("orders", { partition: 0 })
        .next(),
    ).rejects.toMatchObject({ code: "unauthenticated" });
  });
  test("gives up on agents nobody has ever heard from", async () => {
    await expect(quick(nowhere, { retryTimeoutMs: 100 }).consumer("orders", { partition: 0 }).next()).rejects.toMatchObject({ code: "unavailable" });
  });
});

test("an outage that is longer than calls are repeated does not end a consumer", async () => {
  const line = lossy("Fetch", () => "request");
  line.healed = true;
  const { client } = await orders(3, { fetch: line.fetch, retryTimeoutMs: 50 });
  const consumer = client.consumer("orders", { partition: 0, maxWaitMs: 50 });
  await take(consumer, 3);
  line.healed = false;
  const next = consumer.next();
  await new Promise((ok) => setTimeout(ok, 200));
  expect(line.calls).toBeGreaterThan(5);
  line.healed = true;
  await fill(client, 1, 3);
  expect((await next).value?.offset).toBe(3n);
});

test("reads elsewhere when its agent does not answer", async () => {
  const { client, url } = await orders(3);
  expect(await client.agents()).toHaveLength(1);
  const other = quick(nowhere, { endpoints: [url] });
  expect(await take(other.consumer("orders", { partition: 0, stopAtEnd: true }))).toHaveLength(3);
});

describe("a group", () => {
  const billing = { name: "billing", member: "m1" };

  test("resumes where it committed", async () => {
    const { client } = await orders(10);
    const first = client.consumer("orders", { partition: 0, group: billing });
    await first.commit();
    expect(await client.fetchOffset("billing", "orders", 0)).toBeUndefined();
    await take(first, 4);
    await first.commit();
    await take(first, 2);
    await first.commit({ metadata: "after six" });
    await take(first, 1);
    const at = await client.fetchOffset("billing", "orders", 0);
    expect(at).toEqual({
      group: "billing",
      topic: "orders",
      partition: 0,
      offset: 6n,
      generation: 2n,
      member: "m1",
      metadata: "after six",
      agent: "agent-a",
      committed: expect.any(Date),
    });
    expect(Date.now() - (at?.committed.getTime() ?? 0)).toBeLessThan(60_000);

    const next = client.consumer("orders", { partition: 0, group: billing, from: "end", stopAtEnd: true });
    expect((await take(next)).map((r) => r.offset)).toEqual(count(6, 10));
    const other = client.consumer("orders", { partition: 0, group: { name: "search", member: "m1" }, from: 9 });
    expect((await take(other, 1)).map((r) => r.offset)).toEqual([9n]);
  });
  test("is told when another member commits for the same partition", async () => {
    const { client } = await orders(10);
    const one = client.consumer("orders", { partition: 0, group: billing });
    const two = client.consumer("orders", { partition: 0, group: { name: "billing", member: "m2" } });
    await take(one, 2);
    await take(two, 5);
    await two.commit();
    const conflict = await one.commit().catch((e) => e);
    expect(conflict).toBeInstanceOf(OffsetConflictError);
    expect(conflict).toMatchObject({ code: "offset_conflict", current: { member: "m2", offset: 5n, generation: 1n }, message: expect.stringContaining("m2") });
    expect(await client.fetchOffset("billing", "orders", 0)).toMatchObject({ member: "m2", generation: 1n });
    await one.commit();
    await two.commit();
    await take(two, 1);
    await expect(two.commit()).rejects.toMatchObject({ current: { member: "m1", offset: 2n } });
  });
  test("commits what was handed out when it was asked to, one after the other, and nothing twice", async () => {
    const line = lossy("CommitOffset", () => undefined);
    const { client } = await orders(10, { fetch: line.fetch });
    const consumer = client.consumer("orders", { partition: 0, group: billing });
    await take(consumer, 2);
    const first = consumer.commit();
    await take(consumer, 3);
    await Promise.all([first, consumer.commit(), consumer.commit(), consumer.commit()]);
    expect(line.calls).toBe(2);
    expect(await client.fetchOffset("billing", "orders", 0)).toMatchObject({ offset: 5n, generation: 2n });
    await consumer.commit({ metadata: "a note" });
    expect(await client.fetchOffset("billing", "orders", 0)).toMatchObject({ offset: 5n, generation: 3n, metadata: "a note" });
  });
  test("starts at the end if it is told to, and keeps that place", async () => {
    const { client } = await orders(10);
    const consumer = client.consumer("orders", { partition: 0, group: billing, from: "end", maxWaitMs: 10, signal: AbortSignal.timeout(300) });
    await expect(consumer.next()).rejects.toMatchObject({ name: "TimeoutError" });
    await consumer.commit();
    expect(await client.fetchOffset("billing", "orders", 0)).toMatchObject({ offset: 10n, generation: 1n });
  });
  test("needs a name", async () => {
    const { client } = await orders(1);
    const consumer = client.consumer("orders", { partition: 0 });
    await take(consumer, 1);
    await expect(consumer.commit()).rejects.toMatchObject({ code: "invalid" });
  });
  test("that fell behind retention goes on at the log start, or fails if it is told to", async () => {
    const { client } = await orders(5);
    await client.commitOffset({ group: "billing", topic: "orders", partition: 0, offset: 2, member: "m1" });
    const reading = client.consumer("orders", { partition: 0, from: 4, fresh: true });
    await take(reading, 1);
    await fill(client, 1, 5);
    await client.alterTopic("orders", { retentionBytes: 1 });
    await expect.poll(async () => (await client.describePartition("orders", 0)).logStart, { timeout: 5000 }).toBe(5n);

    const strict = client.consumer("orders", { partition: 0, group: billing, fresh: true, onTrimmed: "fail" });
    await expect(strict.next()).rejects.toMatchObject({ code: "offset_out_of_range", message: expect.stringContaining("5") });
    const late = client.consumer("orders", { partition: 0, group: billing, fresh: true });
    expect([(await late.next()).value?.offset, late.skipped]).toEqual([5n, 3n]);
    expect([(await reading.next()).value?.offset, reading.skipped]).toEqual([5n, 0n]);
    const fixed = client.consumer("orders", { partition: 0, from: 1, fresh: true });
    await expect(fixed.next()).rejects.toMatchObject({ code: "offset_out_of_range" });
    const skips = client.consumer("orders", { partition: 0, from: 1, fresh: true, onTrimmed: "skip" });
    expect([(await skips.next()).value?.offset, skips.skipped]).toEqual([5n, 4n]);
  });
});

describe("offsets without a consumer", () => {
  test("are put after the one they build on, or after any", async () => {
    const { client } = await orders(10);
    const put = (offset: number, member: string, on?: bigint) => client.commitOffset({ group: "billing", topic: "orders", partition: 0, offset, member, on });
    expect(await put(3, "m1", 0n)).toMatchObject({ generation: 1n, offset: 3n, member: "m1", metadata: "" });
    await expect(put(4, "m2", 0n)).rejects.toMatchObject({ code: "offset_conflict", current: { member: "m1", offset: 3n } });
    expect(await put(1, "ops")).toMatchObject({ generation: 2n, offset: 1n });
    await expect(put(11, "m1")).rejects.toMatchObject({ code: "offset_out_of_range" });
    await expect(put(1, "")).rejects.toMatchObject({ code: "invalid" });
    await expect(put(-1, "m1")).rejects.toMatchObject({ code: "invalid" });
    await expect(client.fetchOffset("billing", "nope", 0)).rejects.toMatchObject({ code: "topic_not_found" });
  });
  test("lost replies neither repeat nor undo a commit", async () => {
    const line = lossy("CommitOffset", (n) => (["request", "reply", undefined] as const)[n % 3]);
    const { client } = await orders(10, { fetch: line.fetch });
    const consumer = client.consumer("orders", { partition: 0, group: { name: "billing", member: "m1" } });
    for (let i = 0; i < 5; i++) {
      await take(consumer, 2);
      await consumer.commit();
    }
    expect(line.calls).toBeGreaterThan(5);
    expect(await client.fetchOffset("billing", "orders", 0)).toMatchObject({ offset: 10n, generation: 5n });
    expect(await client.commitOffset({ group: "billing", topic: "orders", partition: 0, offset: 3n, member: "ops" })).toMatchObject({ generation: 6n });
  });
  test.each([1, 2, 3])("%i commits in doubt are recognized as our own", async (outages) => {
    const line = lossy("CommitOffset", () => "reply");
    const { client } = await orders(10, { fetch: line.fetch });
    const consumer = client.consumer("orders", { partition: 0, group: { name: "billing", member: "m1" } });
    for (let i = 0; i < outages; i++) {
      await take(consumer, 2);
      const signal = AbortSignal.timeout(60);
      const failed = await consumer.commit({ signal }).catch((e) => e);
      expect([failed.code, failed.cause]).toEqual(["unknown_result", signal.reason]);
    }
    line.healed = true;
    await take(consumer, 1);
    await consumer.commit();
    expect(await client.fetchOffset("billing", "orders", 0)).toMatchObject({ offset: BigInt(outages * 2 + 1), generation: 2n });
  });
  test("a note that is taken back while a commit is in doubt is taken back", async () => {
    const line = lossy("CommitOffset", () => "reply");
    line.healed = true;
    const { client } = await orders(1, { fetch: line.fetch });
    const consumer = client.consumer("orders", { partition: 0, group: { name: "billing", member: "m1" } });
    await take(consumer, 1);
    await consumer.commit({ metadata: "a" });
    line.healed = false;
    await expect(consumer.commit({ metadata: "b", signal: AbortSignal.timeout(60) })).rejects.toMatchObject({ code: "unknown_result" });
    line.healed = true;
    await consumer.commit({ metadata: "a" });
    expect(await client.fetchOffset("billing", "orders", 0)).toMatchObject({ metadata: "a", generation: 3n });
  });
  test("a conflict is one even after a request that got lost", async () => {
    const { client, url } = await orders(3, { fetch: lossy("CommitOffset", (n) => (n === 0 ? "request" : undefined)).fetch });
    const commit = { group: "billing", topic: "orders", partition: 0, member: "m1", offset: 1, on: 0n };
    await quick(url).commitOffset({ ...commit, member: "m2" });
    await expect(client.commitOffset(commit)).rejects.toMatchObject({ code: "offset_conflict", current: { member: "m2" } });
  });
  test("a commit that builds on nothing in particular goes after one that was faster", async () => {
    const commit = { group: "billing", topic: "orders", partition: 0, member: "m1", offset: 1 };
    let raced = false;
    const race = scripted("CommitOffset", async () => {
      if (!raced) await quick(url).commitOffset({ ...commit, member: "m2" });
      raced = true;
      return undefined;
    });
    const { client, url } = await orders(3, { fetch: race });
    expect(await client.commitOffset(commit)).toMatchObject({ member: "m1", generation: 2n });
  });
  test.each([
    [Result.UNKNOWN_RESULT, "unknown_result", "invalid"],
    [Result.UNAVAILABLE, "invalid", undefined],
  ])("an answer of %i before a refusal", async (first, code, cause) => {
    const answers = [first, Result.INVALID_REQUEST];
    const { client } = await orders(1, {
      fetch: scripted("CommitOffset", () => toBinary(CommitOffsetResponseSchema, create(CommitOffsetResponseSchema, { result: answers.shift() ?? 0 }))),
    });
    const failed = await client.commitOffset({ group: "billing", topic: "orders", partition: 0, member: "m1", offset: 1, on: 0n }).catch((e) => e);
    expect([failed.code, failed.cause?.code]).toEqual([code, cause]);
  });
  test("a commit that gives up says whether it may stand", async () => {
    const line = lossy("CommitOffset", () => "request");
    const { client } = await orders(1, { fetch: line.fetch, retryTimeoutMs: 100 });
    const commit = { group: "billing", topic: "orders", partition: 0, offset: 1, member: "m1" };
    await expect(client.commitOffset(commit)).rejects.toMatchObject({ code: "unknown_result", cause: { code: "unavailable" } });
    const why = new Error("changed my mind");
    await expect(client.commitOffset({ ...commit, on: 0n }, { signal: AbortSignal.abort(why) })).rejects.toBe(why);
    await expect(client.fetchOffset("billing", "orders", 0, { signal: AbortSignal.abort(why) })).rejects.toBe(why);
  });
});

test("a group goes on through agents that die, and handles every record in order", async () => {
  const { urls, kill, start } = await cluster(3, { faults: true });
  const client = quick(urls[0] ?? "", { attemptTimeoutMs: 2000 });
  await client.connect();
  await client.createTopic("orders", { partitions: 1 });
  const producer = client.producer("orders", { maxBatchDelayMs: 1 });
  const total = 300;
  const writing = (async () => {
    for (let i = 0; i < total; i++) {
      void producer.send({ value: `${i}` });
      await new Promise((ok) => setTimeout(ok, 3));
    }
    await producer.close();
  })();
  const handled: number[] = [];
  for (let member = 0; handled.at(-1) !== total - 1; member++) {
    const consumer = client.consumer("orders", { partition: 0, group: { name: "billing", member: `m${member}` }, maxWaitMs: 50 });
    let mine = 0;
    for await (const r of consumer) {
      handled.push(Number(r.text()));
      if (++mine % 10 === 0) await consumer.commit();
      if (mine === 75 || handled.at(-1) === total - 1) break;
    }
    if (member < 2) {
      const { owner } = await client.describePartition("orders", 0);
      await kill(owner);
      await start(owner);
    }
  }
  await writing;
  // Members committed every tenth record and left after 75, so the next one did five again.
  expect(new Set(handled).size).toBe(total);
  expect(handled.filter((v, i) => i > 0 && v !== (handled[i - 1] ?? 0) + 1 && v !== (handled[i - 1] ?? 0) - 4)).toEqual([]);
});
