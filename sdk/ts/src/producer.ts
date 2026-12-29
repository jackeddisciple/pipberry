import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { comeBack, failure, refusal } from "./answers.ts";
import type { CallOptions, Client } from "./client.ts";
import { PipberryError } from "./errors.ts";
import * as pb from "./gen/pipberry/v1/log_pb.ts";
import { keyOf, type Routes } from "./routes.ts";
import { sleep, unless } from "./time.ts";

/** The largest record any topic takes, measured as 16 bytes plus key and value, plus 4 bytes, name and value per header. */
export const MAX_RECORD_BYTES = 8 << 20;

/** Text is sent as UTF-8. */
export type Bytes = Uint8Array | string;

export interface ProducerRecord {
  value: Bytes;
  /** Records with the same key go to the same partition. Those without one take turns. An empty key is a key. */
  key?: Bytes | null | undefined;
  /** By name, or as pairs if a name comes more than once. */
  headers?: Readonly<Record<string, Bytes>> | Iterable<readonly [name: string, value: Bytes]> | undefined;
  /** Sends the record here, whatever its key. */
  partition?: number | undefined;
}

/** Where a record was written. */
export interface Sent {
  partition: number;
  offset: bigint;
}

export interface ProducerOptions {
  /** The batch of a partition leaves when it has this many bytes, 1 MiB unless given and 8 MiB at most, */
  maxBatchBytes?: number | undefined;
  /** or this long after its first record, 10 ms unless given. */
  maxBatchDelayMs?: number | undefined;
  /** How long a batch is repeated while nobody can say what became of it. As long as calls of the client unless given. */
  retryTimeoutMs?: number | undefined;
}

interface Queued {
  readonly record: pb.Record;
  readonly partition: number | undefined;
  readonly size: number;
  readonly outcome: PromiseWithResolvers<Sent>;
}

/** A partition as the producer sees it. */
interface Lane {
  readonly partition: number;
  sequence: bigint;
  queue: Queued[];
  bytes: number;
  timer: ReturnType<typeof setTimeout> | undefined;
  sending: Promise<void> | undefined;
  broken: PipberryError | undefined;
}

/** What became of a batch: where it starts, or why it failed and whether its sequence is used, still free, or in doubt. */
type Outcome = { first: bigint } | { error: PipberryError; sequence: "used" | "free" | "doubt" };

const encoder = /* @__PURE__ */ new TextEncoder();

/** A copy, so that a retry sends what the first attempt did even if the caller uses the buffer again. */
function bytes(v: Bytes, what: string): Uint8Array<ArrayBuffer> {
  if (typeof v === "string") return encoder.encode(v);
  if (ArrayBuffer.isView(v)) return new Uint8Array(v.buffer, v.byteOffset, v.byteLength).slice();
  throw new PipberryError("invalid", `${what} is neither text nor bytes`);
}

function toWire({ key, value, headers = {} }: ProducerRecord): pb.Record {
  const pairs = Symbol.iterator in headers ? headers : Object.entries(headers);
  return create(pb.RecordSchema, {
    ...(key != null && { key: bytes(key, "the key") }),
    value: bytes(value, "the value"),
    headers: Array.from(pairs, ([name, v]) => {
      if (typeof name !== "string") throw new PipberryError("invalid", "a header has no name");
      return { key: name, value: bytes(v, `the header ${name}`) };
    }),
  });
}

/** The partition a key goes to: FNV-1a of 32 bits, modulo how many there are. Every SDK agrees. */
export function partitionFor(key: Bytes, partitions: number): number {
  let hash = 0x811c9dc5;
  for (const b of typeof key === "string" ? encoder.encode(key) : key) hash = Math.imul(hash ^ b, 0x01000193);
  return (hash >>> 0) % partitions;
}

function uuidv7(): Uint8Array<ArrayBuffer> {
  const id = crypto.getRandomValues(new Uint8Array(16));
  const at = new DataView(id.buffer);
  at.setBigUint64(0, (BigInt(Date.now()) << 16n) | 0x7000n | BigInt(at.getUint16(6) & 0x0fff));
  at.setUint8(8, (at.getUint8(8) & 0x3f) | 0x80);
  return id;
}

const hex = (id: Uint8Array) => Array.from(id, (b) => b.toString(16).padStart(2, "0")).join("");

const closed = () => new PipberryError("closed", "the producer is closed");

/**
 * Sends records to one topic. Those for the same partition are written in the
 * order of the calls, once each: a batch whose outcome is unknown is repeated
 * with the same bytes under the same sequence, which agents write only once.
 */
export class Producer {
  /** A UUIDv7, for finding the producer in a log or a trace. */
  readonly id: string;
  readonly topic: string;
  readonly #id = uuidv7();
  readonly #client: Client;
  readonly #routes: Routes;
  readonly #maxBatchBytes: number;
  readonly #maxBatchDelayMs: number;
  readonly #retryTimeoutMs: number;
  readonly #lanes = new Map<number, Lane>();
  /** Every record without an outcome, in the order of the calls. */
  readonly #open = new Set<Queued>();
  readonly #stop = new AbortController();
  #closed = false;
  #partitions = 0;
  #turn = 0;
  /** Runs while records wait for the number of partitions. */
  #counting: Promise<void> | undefined;
  #waiting: Queued[] = [];

  /** @internal */
  constructor(client: Client, routes: Routes, topic: string, options: ProducerOptions & { retryTimeoutMs: number }) {
    this.id = hex(this.#id).replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
    this.topic = topic;
    this.#client = client;
    this.#routes = routes;
    this.#maxBatchBytes = Math.min(options.maxBatchBytes ?? 1 << 20, MAX_RECORD_BYTES);
    this.#maxBatchDelayMs = options.maxBatchDelayMs ?? 10;
    this.#retryTimeoutMs = options.retryTimeoutMs;
  }

  /**
   * Queues a record and says where it was written. If that fails with
   * `unknown_result` the record may have been written, with anything else it
   * was not. Look at the promise, or at the one of `flush` or `close`.
   */
  send(record: ProducerRecord): Promise<Sent> {
    const outcome = Promise.withResolvers<Sent>();
    try {
      const q = { ...this.#check(record), outcome };
      this.#open.add(q);
      if (this.#counting || (q.partition === undefined && !this.#partitions)) {
        this.#waiting.push(q);
        this.#counting ??= this.#count();
      } else {
        this.#enqueue(q);
      }
    } catch (e) {
      outcome.reject(e);
    }
    return outcome.promise;
  }

  /** Sends what is queued without waiting for more, and fails if one of the records sent before the call does. */
  async flush({ signal }: CallOptions = {}): Promise<void> {
    const outcomes = Promise.allSettled(Array.from(this.#open, (q) => q.outcome.promise));
    if (this.#counting) await unless(signal, this.#counting);
    for (const lane of this.#lanes.values()) this.#depart(lane);
    for (const o of await unless(signal, outcomes)) if (o.status === "rejected") throw o.reason;
  }

  /**
   * Flushes, and takes no more records. If the signal comes first retries end:
   * records on their way fail with `unknown_result`, and those that are queued
   * or that no agent has taken in with `closed`.
   */
  async close({ signal }: CallOptions = {}): Promise<void> {
    this.#closed = true;
    if (signal?.aborted) this.#stop.abort(signal.reason);
    try {
      await this.flush({ signal });
    } finally {
      if (signal?.aborted) this.#stop.abort(signal.reason);
      await this.#counting;
      await Promise.all(Array.from(this.#lanes.values(), (lane) => this.#depart(lane)));
    }
  }

  #check(record: ProducerRecord): Omit<Queued, "outcome"> {
    if (this.#closed) throw closed();
    const { partition } = record;
    if (partition !== undefined && !(Number.isInteger(partition) && partition >= 0 && partition < 2 ** 32))
      throw new PipberryError("invalid", `there is no partition ${partition}`);
    const wire = toWire(record);
    let size = 16 + (wire.key?.length ?? 0) + wire.value.length;
    for (const h of wire.headers) size += 4 + encoder.encode(h.key).length + h.value.length;
    if (size > MAX_RECORD_BYTES) throw new PipberryError("invalid", `the record has ${size} bytes, no topic takes more than ${MAX_RECORD_BYTES}`);
    // What a batch weighs includes the framing of headers, as in the Go SDK.
    return { record: wire, partition, size: size + 4 * wire.headers.length };
  }

  async #count(): Promise<void> {
    let failed: unknown;
    try {
      this.#partitions = (await this.#client.describeTopic(this.topic, { signal: this.#stop.signal })).partitions;
    } catch (e) {
      failed = this.#stop.signal.aborted ? closed() : e;
    }
    this.#counting = undefined;
    for (const q of this.#waiting.splice(0)) {
      if (failed && (q.partition === undefined || this.#stop.signal.aborted)) this.#fail(q, failed);
      else this.#enqueue(q);
    }
  }

  #enqueue(q: Queued) {
    const partition = q.partition ?? (q.record.key ? partitionFor(q.record.key, this.#partitions) : this.#turn++ % this.#partitions);
    let lane = this.#lanes.get(partition);
    if (!lane) {
      lane = { partition, sequence: 0n, queue: [], bytes: 0, timer: undefined, sending: undefined, broken: undefined };
      this.#lanes.set(partition, lane);
    }
    if (lane.broken) return this.#fail(q, notSent(lane.broken));
    lane.queue.push(q);
    lane.bytes += q.size;
    if (lane.bytes >= this.#maxBatchBytes) this.#depart(lane);
    else if (!lane.sending) lane.timer ??= setTimeout(() => this.#depart(lane), this.#maxBatchDelayMs);
  }

  /** Has the queue of a lane sent now. It is empty when the promise is there. */
  #depart(lane: Lane): Promise<void> | undefined {
    clearTimeout(lane.timer);
    lane.timer = undefined;
    if (lane.queue.length > 0) lane.sending ??= this.#send(lane);
    return lane.sending;
  }

  #fail(q: Queued, why: unknown) {
    this.#open.delete(q);
    q.outcome.reject(why);
  }

  /** Sends one batch at a time until none is left. What is queued meanwhile makes the next one. */
  async #send(lane: Lane): Promise<void> {
    while (lane.queue.length > 0) {
      let [records, size] = [0, 0];
      for (const q of lane.queue) {
        if (records > 0 && size + q.size > this.#maxBatchBytes) break;
        records++;
        size += q.size;
      }
      const batch = lane.queue.splice(0, records);
      lane.bytes -= size;
      const outcome = await this.#produce(lane, batch);
      if ("first" in outcome) {
        lane.sequence++;
        for (const [i, q] of batch.entries()) {
          this.#open.delete(q);
          q.outcome.resolve({ partition: lane.partition, offset: outcome.first + BigInt(i) });
        }
        continue;
      }
      if (outcome.sequence === "used") lane.sequence++;
      for (const q of batch) this.#fail(q, outcome.error);
      if (outcome.sequence !== "doubt") continue;
      lane.broken = outcome.error;
      lane.bytes = 0;
      for (const q of lane.queue.splice(0)) this.#fail(q, this.#stop.signal.aborted ? closed() : notSent(outcome.error));
    }
    lane.sending = undefined;
  }

  /** Sends a batch, always the same bytes under the same sequence, until an agent says what became of it or time is up. */
  async #produce(lane: Lane, batch: Queued[]): Promise<Outcome> {
    const { partition, sequence } = lane;
    const signal = this.#stop.signal;
    if (signal.aborted) return { error: closed(), sequence: "doubt" };
    const req = create(pb.ProduceRequestSchema, { topic: this.topic, partition, producerId: this.#id, sequence, records: batch.map((q) => q.record) });
    const key = keyOf(this.topic, partition);
    const what = `${this.topic} partition ${partition} sequence ${sequence}`;
    const unknown = (why: string, cause?: unknown) => new PipberryError("unknown_result", `${what}: ${why}`, { cause });
    const until = performance.now() + this.#retryTimeoutMs;
    // After an attempt with an unknown outcome a refusal does not prove that
    // the sequence is free. Another batch under it could be taken for the first.
    let doubt = false;
    const refused = (error: PipberryError): Outcome =>
      doubt ? { error: unknown(`refused after an attempt with an unknown outcome: ${error.message}`, error), sequence: "doubt" } : { error, sequence: "free" };

    for (let attempt = 0; ; attempt++) {
      const ep = this.#routes.at(key);
      let last: PipberryError;
      let wait = 0;
      try {
        const res = await ep.api.produce(req, { timeoutMs: this.#routes.attemptTimeoutMs, signal });
        switch (res.result) {
          case pb.Result.COMMITTED:
          case pb.Result.DUPLICATE:
            if (res.outOfWindow) return { error: unknown("written earlier, but its offsets are no longer known"), sequence: "used" };
            if (res.lastOffset - res.firstOffset + 1n !== BigInt(batch.length))
              return { error: unknown(`the agent says offsets ${res.firstOffset} to ${res.lastOffset} for ${batch.length} records`), sequence: "used" };
            return { first: res.firstOffset };
          case pb.Result.NOT_OWNER:
            last = new PipberryError("not_owner", `the owner is ${res.ownerHint || "somebody else"}`);
            await this.#routes.redirect(key, res.ownerHint, res.ownerEndpoint, ep);
            break;
          case pb.Result.UNKNOWN_RESULT:
          case pb.Result.UNAVAILABLE:
            last = new PipberryError(res.result === pb.Result.UNAVAILABLE ? "unavailable" : "unknown_result", res.reason);
            doubt = true;
            break;
          case pb.Result.OUT_OF_ORDER_SEQUENCE:
          case pb.Result.UNKNOWN_PRODUCER: {
            const code = res.result === pb.Result.UNKNOWN_PRODUCER ? "unknown_producer" : "out_of_order_sequence";
            const error = new PipberryError(code, `${what}: ${res.reason}`);
            return { error: doubt ? unknown(`refused after an attempt with an unknown outcome: ${res.reason}`, error) : error, sequence: "doubt" };
          }
          default: {
            const no = refusal(res);
            if (no) return refused(no);
            return { error: unknown(`the agent answers ${res.result}, which means nothing here`), sequence: "doubt" };
          }
        }
      } catch (e) {
        const failed = ConnectError.from(e);
        last = failure(failed);
        if (failed.code === Code.Unauthenticated || failed.code === Code.PermissionDenied || failed.code === Code.InvalidArgument) return refused(last);
        wait = comeBack(failed);
        if (wait > 0) {
          if (performance.now() + wait > until) return refused(last);
        } else {
          doubt = true;
          this.#routes.rotate(key, ep);
        }
      }
      if (performance.now() >= until) return { error: unknown(`no outcome after ${this.#retryTimeoutMs} ms: ${last.message}`, last), sequence: "doubt" };
      try {
        await sleep(wait + this.#routes.backoff(attempt), signal);
      } catch {
        if (!doubt) return { error: closed(), sequence: "doubt" };
        return { error: unknown(`closed before there was an outcome: ${last.message}`, last), sequence: "doubt" };
      }
    }
  }
}

const notSent = (cause: PipberryError) => new PipberryError("not_sent", `not sent, the partition failed before: ${cause.message}`, { cause });
