import { create, fromBinary, type MessageInitShape, toBinary } from "@bufbuild/protobuf";
import * as pb from "../src/gen/pipberry/v1/log_pb.ts";
import { unless } from "../src/time.ts";

export interface Seen {
  url: string;
  bytes: Uint8Array;
  req: pb.ProduceRequest;
}

type Script = (seen: Seen, n: number, forward: () => Promise<Response>) => Promise<Response> | Response;

/** Sees every produce request on its way to an agent, and may answer in the agent's place. */
export function front(script: Script = (_, _n, forward) => forward()) {
  const seen: Seen[] = [];
  const answer: typeof fetch = async (url, how) => {
    if (!String(url).endsWith("/Produce")) return fetch(url, how);
    const bytes = new Uint8Array(await new Response(how?.body ?? null).arrayBuffer());
    const one = { url: String(url), bytes, req: fromBinary(pb.ProduceRequestSchema, bytes) };
    seen.push(one);
    return script(one, seen.length - 1, () => fetch(url, how));
  };
  const through: typeof fetch = (url, how) => unless(how?.signal ?? undefined, answer(url, how));
  return { fetch: through, seen };
}

/** An agent's answer to a produce request. */
export const says = (answer: MessageInitShape<typeof pb.ProduceResponseSchema>, agent = "agent-a"): Response =>
  new Response(toBinary(pb.ProduceResponseSchema, create(pb.ProduceResponseSchema, answer)), {
    headers: { "Content-Type": "application/proto", "Pipberry-Agent": agent },
  });

/** An answer that is an error, as the Connect protocol has it. */
export const fails = (status: number, code: string): Response => Response.json({ code, message: `scripted ${code}` }, { status });

export const lost = (): never => {
  throw new TypeError("fetch failed", { cause: new Error("read ECONNRESET") });
};
