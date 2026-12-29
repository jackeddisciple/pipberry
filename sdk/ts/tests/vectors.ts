// Runs a conformance vector. It needs nothing but fetch, so that every runtime can.
import type { Client, ClientOptions, ProducerRecord } from "../src/index.ts";

interface VectorRecord {
  key?: string;
  value: string;
  size?: number;
  headers?: Record<string, string>;
}

export interface Vector {
  name: string;
  description: string;
  topic: { name: string };
  producer: { retry_timeout_ms?: number };
  steps: { send?: { partition: number; records: VectorRecord[] }; trim?: object; read?: object }[];
}

/** What the package exports, as far as this needs it. */
export interface Sdk {
  createClient(options: ClientOptions): Client;
}

export async function post<T>(url: string, body: unknown): Promise<T> {
  const res = await fetch(url, { method: "POST", body: JSON.stringify(body) });
  if (!res.ok) throw new Error(`${url}: ${res.status} ${await res.text()}`);
  return (res.status === 204 ? undefined : await res.json()) as T;
}

const codeOf = (e: unknown) => (e as { code?: string }).code ?? `unmapped: ${e}`;

/** Every difference between what happened and what the vector expects. The agents are at an address of sdk/conformance/cmd/agents. */
export async function run(sdk: Sdk, agents: string, v: Vector): Promise<string[]> {
  const { id, urls } = await post<{ id: string; urls: string[] }>(`${agents}/clusters`, { vector: v.name });
  const [baseUrl = "", ...endpoints] = urls;
  const client = sdk.createClient({ baseUrl, endpoints, backoffMs: { base: 1, max: 10 } });
  const producer = client.producer(v.topic.name, { maxBatchDelayMs: 3_600_000, retryTimeoutMs: v.producer.retry_timeout_ms ?? 30_000 });
  const results: { offset?: number; error?: string }[] = [];
  for (const { send } of v.steps) {
    if (!send) continue;
    const sent = send.records.map(({ key, value, size = 0, headers = {} }) => {
      const record: ProducerRecord = { value: value.padEnd(size, "x"), headers, partition: send.partition };
      return producer.send(key === undefined ? record : { ...record, key });
    });
    await producer.flush().catch(() => {});
    for (const one of await Promise.allSettled(sent)) {
      results.push(one.status === "fulfilled" ? { offset: Number(one.value.offset) } : { error: codeOf(one.reason) });
    }
  }
  return (await post<{ diffs: string[] }>(`${agents}/clusters/${id}/check`, { results, reads: [] })).diffs;
}
