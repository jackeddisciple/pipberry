import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import { FetchResponseSchema, LogService, ProduceRequestSchema, RecordSchema, Result } from "../src/gen/pipberry/v1/log_pb.ts";

const hex = (b: Uint8Array) => Buffer.from(b).toString("hex");

test("offsets keep every digit past 2^53", () => {
  const offset = 2n ** 63n + 1n;
  const read = fromBinary(
    FetchResponseSchema,
    toBinary(FetchResponseSchema, create(FetchResponseSchema, { result: Result.OK, records: [{ offset }], highWatermark: offset + 1n })),
  );
  expect(read.records[0]?.offset).toBe(9223372036854775809n);
  expect(read.highWatermark).toBe(9223372036854775810n);
});

test("an empty key is not the same as none", () => {
  expect(hex(toBinary(RecordSchema, create(RecordSchema, { value: new Uint8Array([1]) })))).toBe("120101");
  expect(hex(toBinary(RecordSchema, create(RecordSchema, { key: new Uint8Array(), value: new Uint8Array([1]) })))).toBe("0a00120101");
  expect(fromBinary(RecordSchema, Buffer.from("120101", "hex")).key).toBeUndefined();
  expect(fromBinary(RecordSchema, Buffer.from("0a00120101", "hex")).key).toHaveLength(0);
});

test("a request has the bytes that Go gives it", () => {
  const request = create(ProduceRequestSchema, {
    topic: "orders",
    partition: 3,
    producerId: new Uint8Array(16).fill(7),
    sequence: 300n,
    records: [{ key: Buffer.from("k"), value: Buffer.from("v"), headers: [{ key: "h", value: Buffer.from("w") }] }],
  });
  expect(hex(toBinary(ProduceRequestSchema, request))).toBe("0a066f726465727310031a100707070707070707070707070707070720ac022a0e0a016b1201761a060a0168120177");
});

test("the service has every call", () => {
  expect(LogService.methods.map((m) => m.name)).toEqual([
    "Produce",
    "Fetch",
    "CommitOffset",
    "FetchOffset",
    "CreateTopic",
    "AlterTopic",
    "DescribeTopic",
    "ListTopics",
    "DescribePartition",
    "DescribeAgent",
    "DescribeCluster",
    "TakeOverPartition",
    "HandOffPartition",
  ]);
});
