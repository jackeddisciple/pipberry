import { createClient as rpc } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import { inject, onTestFinished } from "vitest";
import { LogService, ReadMode, Result } from "../src/gen/pipberry/v1/log_pb.ts";
import { type Client, type ClientOptions, createClient } from "../src/index.ts";

/** Asks the program that runs the agents for something. */
export async function ask<T>(path: string, body?: unknown): Promise<T> {
  const res = await fetch(inject("agents") + path, body === undefined ? undefined : { method: "POST", body: JSON.stringify(body) });
  const said = await res.text();
  if (!res.ok) throw new Error(`${path}: ${res.status} ${said}`);
  return (said ? JSON.parse(said) : undefined) as T;
}

interface At {
  id: string;
  url: string;
}

/** Real agents on one bucket in memory, gone when the test is over. With limits there is a token that is held to them. */
export async function cluster(agents: number, how: { token?: string; limits?: string[]; faults?: boolean } = {}) {
  const c = await ask<{ id: string; agents: At[]; token?: string; held?: string }>("/real", { agents, ...how });
  onTestFinished(() => ask(`/real/${c.id}/stop`, {}));
  return {
    urls: c.agents.map((a) => a.url),
    token: c.token,
    held: c.held,
    /** Stops an agent the way a crash does: connections drop and nothing is handed over. */
    kill: (id: string) => ask<void>(`/real/${c.id}/kill/${id}`, {}),
    start: (id: string) => ask<At>(`/real/${c.id}/start/${id}`, {}),
  };
}

/** A client that waits milliseconds where others wait tenths of a second. */
export const quick = (baseUrl: string, options: Omit<ClientOptions, "baseUrl"> = {}): Client => createClient({ baseUrl, backoffMs: { base: 1, max: 10 }, ...options });

/** An address where nobody listens. */
export const nowhere = "http://127.0.0.1:1";

/** What a partition holds, read without the code under test. */
export async function logOf(url: string, topic: string, partition: number, token = ""): Promise<{ offset: bigint; key: string | undefined; value: string; headers: string[] }[]> {
  const { fetch: read } = rpc(LogService, createConnectTransport({ baseUrl: url, useBinaryFormat: true }));
  const text = (b: Uint8Array) => new TextDecoder().decode(b);
  const log = [];
  for (let offset = 0n; ; ) {
    const res = await read({ topic, partition, offset, mode: ReadMode.FRESH }, { headers: { Authorization: `Bearer ${token}` } });
    if (res.result !== Result.OK) throw new Error(`fetch at ${offset}: ${Result[res.result]} ${res.reason}`);
    for (const r of res.records) {
      log.push({ offset: r.offset, key: r.key && text(r.key), value: text(r.value), headers: r.headers.map((h) => `${h.key}=${text(h.value)}`) });
      offset = r.offset + 1n;
    }
    if (offset >= res.highWatermark) return log;
  }
}
