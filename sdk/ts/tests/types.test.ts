// Judged by the compiler: every line here is wrong if the types are.
import { expectTypeOf, test } from "vitest";
import {
  type AgentInfo,
  type Bytes,
  type Client,
  type Consumer,
  type ConsumerRecord,
  createClient,
  type ErrorCode,
  type GroupOffset,
  OffsetConflictError,
  type PartitionInfo,
  PipberryError,
  type Producer,
  type Sent,
  type Topic,
} from "../src/index.ts";

declare const client: Client;
declare const producer: Producer;
declare const consumer: Consumer;
declare const record: ConsumerRecord;

test("offsets, generations and sizes of a log are bigint", () => {
  expectTypeOf<Sent>().toEqualTypeOf<{ partition: number; offset: bigint }>();
  expectTypeOf<Consumer["offset" | "highWatermark" | "logStart" | "skipped"]>().toEqualTypeOf<bigint>();
  expectTypeOf<ConsumerRecord["offset"]>().toEqualTypeOf<bigint>();
  expectTypeOf<GroupOffset["offset" | "generation"]>().toEqualTypeOf<bigint>();
  expectTypeOf<PartitionInfo["epoch" | "head" | "nextOffset" | "logStart"]>().toEqualTypeOf<bigint>();
  expectTypeOf<Topic["revision" | "retentionMs" | "retentionBytes"]>().toEqualTypeOf<bigint>();
});

test("what comes back is known", () => {
  expectTypeOf(createClient).returns.toEqualTypeOf<Client>();
  expectTypeOf<Client["producer"]>().returns.toEqualTypeOf<Producer>();
  expectTypeOf<Client["consumer"]>().returns.toEqualTypeOf<Consumer>();
  expectTypeOf<Producer["send"]>().returns.resolves.toEqualTypeOf<Sent>();
  expectTypeOf<Client["fetchOffset"]>().returns.resolves.toEqualTypeOf<GroupOffset | undefined>();
  expectTypeOf<Client["createTopic"]>().returns.resolves.toEqualTypeOf<{ topic: Topic; created: boolean }>();
  expectTypeOf<Client["alterTopic"]>().returns.resolves.toEqualTypeOf<{ topic: Topic; changed: boolean }>();
  expectTypeOf<Client["listTopics"]>().returns.resolves.toEqualTypeOf<Topic[]>();
  expectTypeOf<Client["agents"]>().returns.resolves.toEqualTypeOf<AgentInfo[]>();
  expectTypeOf<ConsumerRecord["key"]>().toEqualTypeOf<Uint8Array | undefined>();
  expectTypeOf<ConsumerRecord["value"]>().toEqualTypeOf<Uint8Array>();
});

test("a consumer is an async iterator of records", () => {
  expectTypeOf<Consumer>().toExtend<AsyncIterableIterator<ConsumerRecord, undefined>>();
  expectTypeOf<Consumer["next"]>().returns.resolves.toEqualTypeOf<IteratorResult<ConsumerRecord, undefined>>();
  const loop = async () => {
    for await (const r of consumer) expectTypeOf(r).toEqualTypeOf<ConsumerRecord>();
  };
  expectTypeOf(loop).returns.resolves.toBeVoid();
});

test("JSON is unknown until somebody says what it is", () => {
  const parse = () => [record.json(), record.json<{ qty: number }>()] as const;
  expectTypeOf(parse).returns.toEqualTypeOf<readonly [unknown, { qty: number }]>();
});

test("errors can be told apart", () => {
  expectTypeOf<PipberryError["code"]>().toEqualTypeOf<ErrorCode>();
  expectTypeOf<ErrorCode>().extract<"unknown_result" | "not_sent">().toEqualTypeOf<"unknown_result" | "not_sent">();
  expectTypeOf<OffsetConflictError>().toExtend<PipberryError>();
  const caught = (e: unknown) => (e instanceof OffsetConflictError ? e.current : e instanceof PipberryError ? e.code : undefined);
  expectTypeOf(caught).returns.toEqualTypeOf<GroupOffset | ErrorCode | undefined>();
});

test("whatever may be left out may also be undefined", () => {
  const signal: AbortSignal | undefined = undefined;
  const token: string | undefined = undefined;
  const pairs: readonly (readonly [string, string])[] = [];
  const right = () => {
    createClient({ baseUrl: "http://localhost:9090", token, fetch: undefined });
    client.consumer("orders", { partition: 0, from: undefined, signal, group: undefined });
    client.producer("orders", { maxBatchDelayMs: undefined });
    for (const value of ["text", new Uint8Array(1), Buffer.from("x"), crypto.getRandomValues(new Uint8Array(1))] satisfies Bytes[]) {
      producer.send({ value, key: null, headers: new Map([["trace", value]]) });
    }
    producer.send({ value: "x", headers: pairs });
  };
  expectTypeOf(right).returns.toBeVoid();
});

test("mistakes do not compile", () => {
  const wrong = () => {
    // @ts-expect-error an address is needed
    createClient({});
    // @ts-expect-error a record has a value
    producer.send({ key: "order-42" });
    // @ts-expect-error objects are not turned into JSON behind your back
    producer.send({ value: { qty: 1 } });
    // @ts-expect-error a misspelled option is not ignored
    client.producer("orders", { maxBatchDelay: 10 });
    // @ts-expect-error a consumer reads one partition
    client.consumer("orders", {});
    // @ts-expect-error it starts at the beginning, at the end or at an offset
    client.consumer("orders", { partition: 0, from: "middle" });
    // @ts-expect-error a group has members
    client.consumer("orders", { partition: 0, group: { name: "billing" } });
    // @ts-expect-error the size of a commit group is there to stay
    client.alterTopic("orders", { cgSize: 4 });
    // @ts-expect-error offsets are not numbers
    record.offset + 1;
    // @ts-expect-error where a consumer is follows from what it read
    consumer.offset = 0n;
  };
  expectTypeOf(wrong).returns.toBeVoid();
});
