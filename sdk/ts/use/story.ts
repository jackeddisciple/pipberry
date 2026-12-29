// What a program does with the package, for any runtime that has fetch.
import type { Vector } from "../tests/vectors.ts";
import { post, run, type Sdk } from "../tests/vectors.ts";

/** Runs every vector, then a producer and a group whose agents die. Says how many vectors there were and what went wrong. */
export async function story(sdk: Sdk, agents: string): Promise<{ vectors: number; wrong: string[] }> {
  const vectors: Vector[] = await (await fetch(`${agents}/vectors`)).json();
  const wrong: string[] = [];
  for (const v of vectors) wrong.push(...(await run(sdk, agents, v)).map((d) => `${v.name}: ${d}`));
  return { vectors: vectors.length, wrong: [...wrong, ...(await failover(sdk, agents))] };
}

async function failover(sdk: Sdk, agents: string): Promise<string[]> {
  const wrong: string[] = [];
  const cluster = await post<{ id: string; agents: { id: string; url: string }[] }>(`${agents}/real`, { agents: 2, token: "secret" });
  const client = sdk.createClient({ baseUrl: cluster.agents[0]?.url ?? "", token: "secret", backoffMs: { base: 5, max: 50 } });
  await client.connect();
  await client.createTopic("orders", { partitions: 2 });
  const producer = client.producer("orders", { maxBatchDelayMs: 2 });
  const sent = [];
  for (let i = 0; i < 200; i++) {
    sent.push(producer.send({ key: `order ${i % 20}`, value: JSON.stringify({ i }) }));
    if (i === 100) {
      const { owner } = await client.describePartition("orders", 0);
      await post(`${agents}/real/${cluster.id}/kill/${owner}`, {});
    }
  }
  await producer.close();
  const where = await Promise.all(sent);
  for (const partition of [0, 1]) {
    const mine = where.flatMap((s, i) => (s.partition === partition ? [`${s.offset}: {"i":${i}}`] : []));
    const read: string[] = [];
    for (const most of [30, Number.POSITIVE_INFINITY]) {
      const consumer = client.consumer("orders", { partition, stopAtEnd: true, group: { name: "billing", member: `m${most}` } });
      for await (const r of consumer) {
        read.push(`${r.offset}: ${r.text()}`);
        if (read.length === most) break;
      }
      await consumer.commit();
    }
    if (read.join() !== mine.join()) wrong.push(`partition ${partition} has ${read}, not ${mine}`);
  }
  await post(`${agents}/real/${cluster.id}/stop`, {});
  return wrong;
}
