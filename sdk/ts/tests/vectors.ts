// Runs a conformance vector. It needs nothing but fetch, so that every runtime can.
import type { Client, ClientOptions, Consumer, ProducerRecord } from "../src/index.ts";

interface VectorRecord {
  key?: string;
  value: string;
  size?: number;
  headers?: Record<string, string>;
}

interface Read {
  consumer: string;
  partition: number;
  from?: number;
  on_trimmed?: "skip" | "fail";
  records?: number;
}

export interface Vector {
  name: string;
  description: string;
  topic: { name: string };
  producer: { retry_timeout_ms?: number };
  steps: { send?: { partition: number; records: VectorRecord[] }; trim?: object; read?: Read }[];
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

async function readStep(consumer: Consumer, most: number) {
  const offsets: number[] = [];
  let error: string | undefined;
  try {
    for (let r = await consumer.next(); !r.done; r = await consumer.next()) {
      offsets.push(Number(r.value.offset));
      if (offsets.length === most) break;
    }
  } catch (e) {
    error = codeOf(e);
  }
  return { offsets, skipped: Number(consumer.skipped), ...(error && { error }) };
}

/** Every difference between what happened and what the vector expects. The agents are at an address of sdk/conformance/cmd/agents. */
export async function run(sdk: Sdk, agents: string, v: Vector): Promise<string[]> {
  const { id, urls } = await post<{ id: string; urls: string[] }>(`${agents}/clusters`, { vector: v.name });
  const [baseUrl = "", ...endpoints] = urls;
  const client = sdk.createClient({ baseUrl, endpoints, backoffMs: { base: 1, max: 10 } });
  const producer = client.producer(v.topic.name, { maxBatchDelayMs: 3_600_000, retryTimeoutMs: v.producer.retry_timeout_ms ?? 30_000 });
  const results: { offset?: number; error?: string }[] = [];
  const reads: { offsets: number[]; skipped?: number; error?: string }[] = [];
  const consumers = new Map<string, Consumer>();
  for (const { send, trim, read } of v.steps) {
    if (trim) await post(`${agents}/clusters/${id}/trim`, trim);
    if (read) {
      const { from, on_trimmed: onTrimmed, partition } = read;
      const consumer = consumers.get(read.consumer) ?? client.consumer(v.topic.name, { partition, from, onTrimmed, stopAtEnd: true });
      consumers.set(read.consumer, consumer);
      reads.push(await readStep(consumer, read.records ?? Number.POSITIVE_INFINITY));
    }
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
  return (await post<{ diffs: string[] }>(`${agents}/clusters/${id}/check`, { results, reads })).diffs;
}
