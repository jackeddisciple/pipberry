import { refusal, unsettled } from "./answers.ts";
import type { CallOptions, Client } from "./client.ts";
import { PipberryError } from "./errors.ts";
import * as pb from "./gen/pipberry/v1/log_pb.ts";
import { type GroupOffset, OffsetConflictError } from "./offsets.ts";
import { keyOf, type Routes } from "./routes.ts";
import { int64, request } from "./wire.ts";

export interface ConsumerOptions {
  partition: number;
  /** Where to start: at the beginning unless given, which is wherever the log starts, at the end, or at an offset. */
  from?: "beginning" | "end" | bigint | number | undefined;
  /** Reads the newest commit with every fetch, instead of what the agent knew a moment ago. */
  fresh?: boolean | undefined;
  /** Ends once everything there is has been read, instead of waiting for more. */
  stopAtEnd?: boolean | undefined;
  /** How long a fetch at the end waits for records, 5 seconds unless given. */
  maxWaitMs?: number | undefined;
  /** How much a fetch reads. The agent decides unless given. */
  maxBytes?: number | undefined;
  /**
   * What to do if retention has trimmed the next record: go on where the log
   * starts, or fail with `offset_out_of_range`. Unless given a consumer that
   * starts at the beginning goes on, and one that starts elsewhere fails.
   */
  onTrimmed?: "skip" | "fail" | undefined;
  /** Starts where this group is, if it is anywhere, and lets `commit` move it. */
  group?: { name: string; member: string } | undefined;
  /** Ends the consumer, which then fails with the reason of the signal. */
  signal?: AbortSignal | undefined;
}

export interface CommitOptions extends CallOptions {
  /** A note of up to 4096 bytes that is kept with the offset. */
  metadata?: string | undefined;
}

const decoder = /* @__PURE__ */ new TextDecoder();

export class ConsumerRecord {
  readonly partition: number;
  readonly offset: bigint;
  /** When the batch was committed, by the clock of the agent. */
  readonly timestamp: Date;
  /** Nothing for a record without a key, which is not the same as an empty one. */
  readonly key: Uint8Array | undefined;
  readonly value: Uint8Array;
  readonly headers: [name: string, value: Uint8Array][];

  /** @internal */
  constructor(partition: number, r: pb.FetchedRecord) {
    this.partition = partition;
    this.offset = r.offset;
    this.timestamp = new Date(Number(r.timestampMs));
    this.key = r.key;
    this.value = r.value;
    this.headers = r.headers.map((h) => [h.key, h.value]);
  }

  /** The value as text. */
  text(): string {
    return decoder.decode(this.value);
  }

  /** The value parsed as JSON. */
  json<T = unknown>(): T {
    return JSON.parse(this.text());
  }
}

const ignore = () => {};

/**
 * Reads one partition in the order of its offsets, with `for await` or `next`.
 * Leaving a loop does not end it: the next loop goes on after the last record,
 * also after an error. A record may be handed out again by another consumer, so
 * handle them in a way that does no harm twice, by offset for instance.
 */
export class Consumer implements AsyncIterableIterator<ConsumerRecord, undefined> {
  readonly topic: string;
  readonly partition: number;
  readonly #client: Client;
  readonly #routes: Routes;
  readonly #options: ConsumerOptions;
  readonly #retryTimeoutMs: number;
  readonly #onTrimmed: "skip" | "fail";
  readonly #request: pb.FetchRequest;
  #offset: bigint;
  /** Takes the place of the offset until there is one. */
  #from: "beginning" | "end" | "offset";
  #highWatermark = 0n;
  #logStart = 0n;
  #skipped = 0n;
  #started = false;
  #records: pb.FetchedRecord[] = [];
  #taken = 0;
  #calls: Promise<unknown> = Promise.resolve();

  #joined = false;
  /** The newest commit of the group this consumer knows, and those of its own on top of it that may stand. */
  #at: GroupOffset | undefined;
  #doubt: Pick<GroupOffset, "offset" | "member" | "metadata">[] = [];
  #commits: Promise<unknown> = Promise.resolve();

  /** @internal */
  constructor(client: Client, routes: Routes, topic: string, options: ConsumerOptions, retryTimeoutMs: number) {
    const { partition, from = "beginning", fresh, maxBytes = 0 } = options;
    this.topic = topic;
    this.partition = partition;
    this.#client = client;
    this.#routes = routes;
    this.#options = options;
    this.#retryTimeoutMs = retryTimeoutMs;
    this.#onTrimmed = options.onTrimmed ?? (from === "beginning" ? "skip" : "fail");
    this.#from = typeof from === "string" ? from : "offset";
    this.#offset = typeof from === "string" ? 0n : int64(from);
    this.#request = request(pb.FetchRequestSchema, {
      topic,
      partition,
      offset: this.#offset,
      maxBytes,
      maxWaitMs: options.stopAtEnd ? 0 : (options.maxWaitMs ?? 5_000),
      mode: fresh ? pb.ReadMode.FRESH : pb.ReadMode.CACHED,
    });
  }

  /** The offset of the record that comes next. */
  get offset(): bigint {
    return this.#offset;
  }

  /** The offset the next record to be written gets, as of the last fetch. */
  get highWatermark(): bigint {
    return this.#highWatermark;
  }

  /** The oldest offset the log still holds, as of the last fetch. */
  get logStart(): bigint {
    return this.#logStart;
  }

  /** How many records retention trimmed before this consumer got to them. */
  get skipped(): bigint {
    return this.#skipped;
  }

  [Symbol.asyncIterator](): this {
    return this;
  }

  /** The next record, once there is one. Calls that do not wait for each other get theirs in order. */
  next(): Promise<IteratorResult<ConsumerRecord, undefined>> {
    const mine = this.#calls.then(() => this.#next());
    this.#calls = mine.then(ignore, ignore);
    return mine;
  }

  /**
   * Says that every record handed out so far is done, also the one a loop is
   * at, so the group goes on after them. Does nothing if it is there already.
   * Commit every few seconds rather than for each record.
   *
   * An `OffsetConflictError` means that another member commits for this
   * partition too, and that nothing was written. Stop, or commit again to go on
   * nevertheless. After `unknown_result` the next commit finds out.
   */
  commit({ metadata = "", signal }: CommitOptions = {}): Promise<void> {
    const { group } = this.#options;
    if (!group) return Promise.reject(new PipberryError("invalid", "the consumer has no group"));
    if (!this.#started) return Promise.resolve();
    const commit = { offset: this.#offset, member: group.member, metadata };
    const mine = this.#commits.then(() => this.#commit(group.name, commit, signal));
    this.#commits = mine.then(ignore, ignore);
    return mine;
  }

  async #next(): Promise<IteratorResult<ConsumerRecord, undefined>> {
    for (;;) {
      this.#options.signal?.throwIfAborted();
      const record = this.#records[this.#taken];
      if (record) {
        this.#taken++;
        this.#offset = record.offset + 1n;
        return { done: false, value: new ConsumerRecord(this.partition, record) };
      }
      if (this.#started && this.#options.stopAtEnd && this.#offset >= this.#highWatermark) return { done: true, value: undefined };
      await this.#fetch();
    }
  }

  async #fetch(): Promise<void> {
    await this.#join();
    const { signal } = this.#options;
    // Past any log, which an agent answers with where the log ends.
    const toEnd = !this.#started && this.#from === "end";
    const waitMs = toEnd ? 0 : this.#request.maxWaitMs;
    for (;;) {
      const req = { ...this.#request, offset: toEnd ? 2n ** 64n - 1n : this.#offset, maxWaitMs: waitMs };
      const res = await this.#routes.ask(keyOf(this.topic, this.partition), (api, how) => api.fetch(req, how), {
        signal,
        waitMs,
        retryTimeoutMs: this.#started ? Number.POSITIVE_INFINITY : this.#retryTimeoutMs,
        open: unsettled,
      });
      if (res.result === pb.Result.OFFSET_OUT_OF_RANGE) {
        if (this.#passTrimmed(res.logStart)) continue;
        throw new PipberryError("offset_out_of_range", `there is no offset ${this.#offset}, the log goes from ${res.logStart} to ${res.highWatermark}`);
      }
      const no = refusal(res);
      if (no) throw no;
      this.#highWatermark = res.highWatermark;
      this.#logStart = res.logStart;
      if (toEnd) this.#offset = res.highWatermark;
      this.#started = true;
      this.#records = res.records;
      this.#taken = 0;
      return;
    }
  }

  /** Goes on at the start of the log if the next record is no longer there, unless it may not. */
  #passTrimmed(logStart: bigint): boolean {
    if (this.#offset >= logStart) return false;
    // Whoever starts at the beginning, wherever that is, has missed nothing.
    if (this.#started || this.#from !== "beginning") {
      if (this.#onTrimmed === "fail") return false;
      this.#skipped += logStart - this.#offset;
    }
    this.#offset = logStart;
    return true;
  }

  /** Finds out where the group is before the first fetch. */
  async #join(): Promise<void> {
    const { group, signal } = this.#options;
    if (!group || this.#joined) return;
    this.#at = await this.#client.fetchOffset(group.name, this.topic, this.partition, { signal });
    this.#joined = true;
    if (!this.#at) return;
    this.#offset = this.#at.offset;
    this.#from = "offset";
  }

  async #commit(group: string, commit: { offset: bigint; member: string; metadata: string }, signal: AbortSignal | undefined): Promise<void> {
    const same = (c: { offset: bigint; member: string; metadata: string }) => (d: typeof c) => c.offset === d.offset && c.member === d.member && c.metadata === d.metadata;
    const on = this.#at?.generation ?? 0n;
    if (this.#at?.offset === commit.offset && this.#at.metadata === commit.metadata && this.#doubt.length === 0) return;
    try {
      this.#at = await this.#client.commitOffset({ group, topic: this.topic, partition: this.partition, ...commit, on }, { signal });
      this.#doubt = [];
    } catch (e) {
      if (e instanceof OffsetConflictError) {
        const ours = e.current.generation === on + 1n && this.#doubt.some(same(e.current));
        this.#at = e.current;
        this.#doubt = [];
        if (ours) return this.#commit(group, commit, signal);
      } else if (e instanceof PipberryError && e.code === "unknown_result") {
        this.#doubt.push(commit);
      }
      throw e;
    }
  }
}
