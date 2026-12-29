import { ConnectError, type CallOptions as RpcOptions } from "@connectrpc/connect";
import { failure, refusal } from "./answers.ts";
import { Consumer, type ConsumerOptions } from "./consumer.ts";
import { PipberryError } from "./errors.ts";
import * as pb from "./gen/pipberry/v1/log_pb.ts";
import { commitOffset, fetchOffset, type GroupOffset, type OffsetCommit } from "./offsets.ts";
import { Producer, type ProducerOptions } from "./producer.ts";
import { type Endpoint, keyOf, Routes } from "./routes.ts";
import { given, int64, request } from "./wire.ts";

export interface ClientOptions {
  /** An agent to start from, such as `http://localhost:9090`. */
  baseUrl: string;
  /** More agents to start from. The client learns about the others from the ones it reaches. */
  endpoints?: readonly string[] | undefined;
  /** A bearer token, if the agents ask for one. */
  token?: string | undefined;
  /** How long one request may take, 30 seconds unless given. A fetch may take the time it waits for records on top. */
  attemptTimeoutMs?: number | undefined;
  /** The wait before a request is repeated: `base` at first, doubled each time up to `max`, and part of it random. 50 and 2,000 unless given. */
  backoffMs?: { base: number; max: number } | undefined;
  /** What sends the requests, for a proxy or a certificate of your own. The `fetch` of the runtime unless given. */
  fetch?: typeof globalThis.fetch | undefined;
  /** How long a call or a batch is repeated while no agent gives an answer that settles it, two minutes unless given. */
  retryTimeoutMs?: number | undefined;
}

export interface CallOptions {
  /** Ends the call, which then fails with the reason of the signal. */
  signal?: AbortSignal | undefined;
}

/** What a new topic is like. The agent decides on whatever is left out. */
export interface TopicSpec {
  partitions?: number | undefined;
  /** How many partitions share a commit group. */
  cgSize?: number | undefined;
  retentionMs?: bigint | number | undefined;
  retentionBytes?: bigint | number | undefined;
  maxRecordBytes?: number | undefined;
}

/** What is left out stays as it is. Values are absolute, so making a change twice is harmless. */
export interface TopicChange extends Omit<TopicSpec, "cgSize"> {
  /** Makes the change right after that revision or not at all, which is a `conflict`. */
  ifRevision?: bigint | undefined;
}

export interface Topic {
  name: string;
  id: string;
  revision: bigint;
  partitions: number;
  cgSize: number;
  retentionMs: bigint;
  retentionBytes: bigint;
  maxRecordBytes: number;
  created: Date;
}

export interface PartitionInfo {
  topic: string;
  partition: number;
  commitGroup: string;
  owner: string;
  epoch: bigint;
  /** The newest generation of the commit group. */
  head: bigint;
  nextOffset: bigint;
  logStart: bigint;
  sealed: boolean;
  /** Who the group was sealed for. */
  successor?: string;
  /** The generation of the newest checkpoint. */
  checkpoint?: bigint;
  state: string;
  reason?: string;
}

/** Who owns a commit group. After a handoff that is the successor, which may take it. */
export interface Ownership {
  commitGroup: string;
  owner: string;
  epoch: bigint;
}

export interface AgentInfo {
  /** Empty for an address that nobody answers at. */
  id: string;
  cluster: string;
  state: "live" | "leaving" | "dead" | "unreachable" | "unknown";
  /** Known for the addresses the client was given. */
  version?: string;
  mode?: string;
  url: string;
  /** The commit groups it says it serves. */
  groups: string[];
  /** Why an address is unreachable. */
  error?: string;
}

const states: Partial<Record<pb.AgentState, AgentInfo["state"]>> = {
  [pb.AgentState.LIVE]: "live",
  [pb.AgentState.LEAVING]: "leaving",
  [pb.AgentState.DEAD]: "dead",
};

/** Talks to the agents of a cluster. One client is enough for a whole program. */
export class Client {
  readonly #routes: Routes;
  readonly #retryTimeoutMs: number;

  constructor(options: ClientOptions) {
    this.#routes = new Routes(options);
    this.#retryTimeoutMs = options.retryTimeoutMs ?? 120_000;
  }

  /**
   * Fails at once unless an agent answers, and learns which others there are.
   * Calls do without it: they start with the first agent and are repeated
   * elsewhere if that one is not there.
   */
  connect(options: CallOptions = {}): Promise<void> {
    return this.#routes.connect(once(options));
  }

  /** Sends records to a topic. Close it when there are no more. */
  producer(topic: string, options: ProducerOptions = {}): Producer {
    return new Producer(this, this.#routes, topic, { ...options, retryTimeoutMs: options.retryTimeoutMs ?? this.#retryTimeoutMs });
  }

  /**
   * Reads one partition in order. Once it has read it waits out any outage.
   * Before that it gives up as other calls do.
   */
  consumer(topic: string, options: ConsumerOptions): Consumer {
    return new Consumer(this, this.#routes, topic, options, this.#retryTimeoutMs);
  }

  /** Where a consumer group is in a partition, or nothing if it never committed there. */
  fetchOffset(group: string, topic: string, partition: number, options: CallOptions = {}): Promise<GroupOffset | undefined> {
    return fetchOffset(this.#routes, { group, topic, partition }, { ...options, retryTimeoutMs: this.#retryTimeoutMs });
  }

  /**
   * Puts a consumer group at an offset. `on` is the generation this builds on,
   * and if somebody committed since it fails with an `OffsetConflictError`.
   * Without `on` it commits whatever others did. If it fails with
   * `unknown_result` the commit may stand, and is safe to repeat.
   */
  commitOffset(commit: OffsetCommit, options: CallOptions = {}): Promise<GroupOffset> {
    return commitOffset(this.#routes, commit, { ...options, retryTimeoutMs: this.#retryTimeoutMs });
  }

  /** Creates a topic, or finds that there is one just like it. */
  async createTopic(name: string, spec: TopicSpec = {}, options?: CallOptions): Promise<{ topic: Topic; created: boolean }> {
    const req = request(pb.CreateTopicRequestSchema, {
      name,
      partitions: spec.partitions ?? 0,
      cgSize: spec.cgSize ?? 0,
      retentionMs: int64(spec.retentionMs ?? 0),
      retentionBytes: int64(spec.retentionBytes ?? 0),
      maxRecordBytes: spec.maxRecordBytes ?? 0,
    });
    const { topic, created } = await this.#call((api, how) => api.createTopic(req, how), options);
    return { topic: topicOf(topic), created };
  }

  /** Changes a topic. `changed` is false if it was like that already. */
  async alterTopic(name: string, change: TopicChange, options?: CallOptions): Promise<{ topic: Topic; changed: boolean }> {
    const req = request(pb.AlterTopicRequestSchema, {
      name,
      ...given({
        partitions: change.partitions,
        retentionMs: change.retentionMs === undefined ? undefined : int64(change.retentionMs),
        retentionBytes: change.retentionBytes === undefined ? undefined : int64(change.retentionBytes),
        maxRecordBytes: change.maxRecordBytes,
        ifRevision: change.ifRevision,
      }),
    });
    const { topic, changed } = await this.#call((api, how) => api.alterTopic(req, how), options);
    return { topic: topicOf(topic), changed };
  }

  async describeTopic(name: string, options?: CallOptions): Promise<Topic> {
    const req = request(pb.DescribeTopicRequestSchema, { name });
    return topicOf((await this.#call((api, how) => api.describeTopic(req, how), options)).topic);
  }

  async listTopics(options?: CallOptions): Promise<Topic[]> {
    return (await this.#call((api, how) => api.listTopics({}, how), options)).topics.map(topicOf);
  }

  async describePartition(topic: string, partition: number, options?: CallOptions): Promise<PartitionInfo> {
    const req = request(pb.DescribePartitionRequestSchema, { topic, partition });
    const p = await this.#call((api, how) => api.describePartition(req, how), options);
    return {
      topic: p.topic,
      partition: p.partition,
      commitGroup: p.commitGroup,
      owner: p.owner,
      epoch: p.epoch,
      head: p.headGeneration,
      nextOffset: p.nextOffset,
      logStart: p.logStart,
      sealed: p.sealed,
      state: p.state,
      ...(p.successor && { successor: p.successor }),
      ...(p.checkpointGeneration && { checkpoint: p.checkpointGeneration }),
      ...(p.reason && { reason: p.reason }),
    };
  }

  /**
   * Has an agent claim the partition's commit group with an epoch change, the
   * client's first one unless named. It serves the group when this returns. If
   * another agent was faster the error is `not_owner`.
   */
  async takeOverPartition(topic: string, partition: number, { agent = "", ...options }: CallOptions & { agent?: string | undefined } = {}): Promise<Ownership> {
    const req = request(pb.TakeOverPartitionRequestSchema, { topic, partition });
    const ep = await this.#routes.named(agent);
    return ownership(await this.#once((how) => ep.api.takeOverPartition(req, how), options));
  }

  /**
   * Has the owner commit what it accepted and seal the partition's commit group
   * for a successor. `force` skips the time an owner keeps a group at least. It
   * is sent once to each agent: a seal that may have landed is not repeated.
   */
  async handOffPartition(
    topic: string,
    partition: number,
    successor: string,
    { force = false, ...options }: CallOptions & { force?: boolean | undefined } = {},
  ): Promise<Ownership> {
    const req = request(pb.HandOffPartitionRequestSchema, { topic, partition, successor, force });
    const key = keyOf(topic, partition);
    const asked = new Set<Endpoint>();
    for (;;) {
      const ep = this.#routes.at(key);
      asked.add(ep);
      const res = await this.#once((how) => ep.api.handOffPartition(req, how), options);
      if (res.result === pb.Result.NOT_OWNER && res.owner) {
        await this.#routes.redirect(key, res.owner, "", ep);
        if (!asked.has(this.#routes.at(key))) continue;
      }
      return ownership(res);
    }
  }

  /** Every agent the cluster knows, and every address the client was given. */
  async agents(options: CallOptions = {}): Promise<AgentInfo[]> {
    const how = { timeoutMs: this.#routes.attemptTimeoutMs, ...once(options) };
    const views: pb.DescribeClusterResponse[] = [];
    const asked = this.#routes.all().map(async (ep): Promise<AgentInfo[]> => {
      try {
        const a = await ep.api.describeAgent({}, how);
        await ep.api.describeCluster({}, how).then(
          (view) => views.push(view),
          () => {},
        );
        return [{ id: a.agentId, cluster: a.cluster, state: "live", version: a.version, mode: a.mode, url: ep.url, groups: [] }];
      } catch (e) {
        options.signal?.throwIfAborted();
        if (!this.#routes.given.includes(ep)) return [];
        return [{ id: "", cluster: "", state: "unreachable", url: ep.url, groups: [], error: ConnectError.from(e).rawMessage }];
      }
    });
    const found = (await Promise.all(asked)).flat();
    const [view] = views;
    for (const a of view?.agents ?? []) {
      let info = found.find((o) => o.id === a.agentId);
      if (!info) {
        info = { id: a.agentId, cluster: view?.cluster ?? "", state: "unknown", url: a.endpoint, groups: [] };
        found.push(info);
      }
      info.state = states[a.state] ?? info.state;
      info.groups = a.ownedGroups.map((g) => g.commitGroup);
    }
    return found.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  }

  #call<T>(rpc: (api: Endpoint["api"], how: RpcOptions) => Promise<T>, { signal }: CallOptions = {}): Promise<T> {
    return this.#routes.ask("", rpc, { signal, retryTimeoutMs: this.#retryTimeoutMs });
  }

  async #once<T>(rpc: (how: RpcOptions) => Promise<T>, options: CallOptions): Promise<T> {
    try {
      return await rpc(once(options));
    } catch (e) {
      options.signal?.throwIfAborted();
      throw failure(ConnectError.from(e));
    }
  }
}

/** Starts a client. Nothing is sent before it is used. */
export const createClient = (options: ClientOptions): Client => new Client(options);

const once = ({ signal }: CallOptions): RpcOptions => (signal ? { signal } : {});

function topicOf(t: pb.TopicConfig | undefined): Topic {
  if (!t) throw new PipberryError("unexpected", "the agent answered without a topic");
  return {
    name: t.name,
    id: t.topicId,
    revision: t.revision,
    partitions: t.partitions,
    cgSize: t.cgSize,
    retentionMs: t.retentionMs,
    retentionBytes: t.retentionBytes,
    maxRecordBytes: t.maxRecordBytes,
    created: new Date(Number(t.createdMs)),
  };
}

function ownership(res: pb.TakeOverPartitionResponse | pb.HandOffPartitionResponse): Ownership {
  if (res.result === pb.Result.OK) return { commitGroup: res.commitGroup, owner: res.owner, epoch: res.epoch };
  if (res.result === pb.Result.NOT_OWNER) throw new PipberryError("not_owner", `the owner is ${res.owner}`);
  throw refusal(res) ?? new PipberryError("unavailable", res.reason);
}
