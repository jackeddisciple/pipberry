import type { CallOptions } from "./client.ts";
import { PipberryError, refusal } from "./errors.ts";
import * as pb from "./gen/pipberry/v1/log_pb.ts";
import { type Asking, keyOf, type Routes } from "./routes.ts";
import { int64, request } from "./wire.ts";

interface Place {
  group: string;
  topic: string;
  partition: number;
}

/** Where a consumer group is in a partition: everything before the offset is done. */
export interface GroupOffset extends Place {
  offset: bigint;
  /** Counts the commits of the group for the partition. */
  generation: bigint;
  member: string;
  metadata: string;
  /** The agent that wrote it. */
  agent: string;
  committed: Date;
}

export interface OffsetCommit extends Place {
  offset: bigint | number;
  /** Who commits. */
  member: string;
  /** A note of up to 4096 bytes that is kept with the offset. */
  metadata?: string | undefined;
  /** The generation this commit builds on, 0 for the first of a group. */
  on?: bigint | undefined;
}

/** Another member committed for the partition since this one last looked: the two of them share it. */
export class OffsetConflictError extends PipberryError {
  /** The commit that stands. */
  readonly current: GroupOffset;

  constructor(current: GroupOffset) {
    const { member, group, topic, partition, offset } = current;
    super("offset_conflict", `another member committed first: ${member} put group ${group} at offset ${offset} of ${topic} partition ${partition}`);
    this.name = "OffsetConflictError";
    this.current = current;
  }
}

type Limits = CallOptions & { retryTimeoutMs: number };

export const unsettled = (answer: { result: pb.Result; reason: string }): PipberryError | undefined => {
  if (answer.result === pb.Result.OK || answer.result === pb.Result.OFFSET_CONFLICT || refusal(answer)) return undefined;
  return new PipberryError(answer.result === pb.Result.UNAVAILABLE ? "unavailable" : "unknown_result", answer.reason);
};

export async function fetchOffset(routes: Routes, at: Place, limits: Limits): Promise<GroupOffset | undefined> {
  const req = request(pb.FetchOffsetRequestSchema, at);
  const res = await routes.ask(keyOf(at.topic, at.partition), (api, how) => api.fetchOffset(req, how), { ...limits, open: unsettled });
  const no = refusal(res);
  if (no) throw no;
  return res.committed && groupOffset(at, res.committed);
}

export async function commitOffset(routes: Routes, commit: OffsetCommit, limits: Limits): Promise<GroupOffset> {
  if (commit.on !== undefined) return commitOn(routes, commit, commit.on, limits);
  for (;;) {
    // A base of its own lets the agents recognize a retry.
    const at = await fetchOffset(routes, commit, limits);
    try {
      return await commitOn(routes, commit, at?.generation ?? 0n, limits);
    } catch (e) {
      if (!(e instanceof OffsetConflictError)) throw e;
    }
  }
}

async function commitOn(routes: Routes, commit: OffsetCommit, onGeneration: bigint, limits: Limits): Promise<GroupOffset> {
  const { group, topic, partition, member, metadata = "" } = commit;
  const req = request(pb.CommitOffsetRequestSchema, { group, topic, partition, offset: int64(commit.offset), member, metadata, onGeneration });
  const asking: Asking<pb.CommitOffsetResponse> = { ...limits, open: unsettled };
  try {
    const res = await routes.ask(keyOf(topic, partition), (api, how) => api.commitOffset(req, how), asking);
    const no = refusal(res);
    if (no) throw no;
    if (!res.committed) throw new PipberryError("unexpected", "the agent answered without a commit");
    const at = groupOffset(commit, res.committed);
    if (res.result === pb.Result.OFFSET_CONFLICT) throw new OffsetConflictError(at);
    return at;
  } catch (e) {
    if (!asking.doubt || e instanceof OffsetConflictError) throw e;
    throw new PipberryError("unknown_result", `the commit may stand: ${e instanceof Error ? e.message : e}`, { cause: e });
  }
}

function groupOffset({ group, topic, partition }: Place, c: pb.CommittedOffset): GroupOffset {
  const { offset, generation, member, metadata, agent } = c;
  return { group, topic, partition, offset, generation, member, metadata, agent, committed: new Date(Number(c.createdMs)) };
}
