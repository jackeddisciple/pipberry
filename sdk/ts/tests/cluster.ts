import { inject, onTestFinished } from "vitest";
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

/** Real agents on one bucket in memory, gone when the test is over. */
export async function cluster(agents: number, how: { token?: string; faults?: boolean } = {}) {
  const c = await ask<{ id: string; agents: At[] }>("/real", { agents, ...how });
  onTestFinished(() => ask(`/real/${c.id}/stop`, {}));
  return {
    urls: c.agents.map((a) => a.url),
    /** Stops an agent the way a crash does: connections drop and nothing is handed over. */
    kill: (id: string) => ask<void>(`/real/${c.id}/kill/${id}`, {}),
    start: (id: string) => ask<At>(`/real/${c.id}/start/${id}`, {}),
  };
}

/** A client that waits milliseconds where others wait tenths of a second. */
export const quick = (baseUrl: string, options: Omit<ClientOptions, "baseUrl"> = {}): Client => createClient({ baseUrl, backoffMs: { base: 1, max: 10 }, ...options });

/** An address where nobody listens. */
export const nowhere = "http://127.0.0.1:1";
