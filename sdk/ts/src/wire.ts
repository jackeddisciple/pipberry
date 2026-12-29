import { create, type DescMessage, type MessageInitShape, type MessageShape, toBinary } from "@bufbuild/protobuf";
import { PipberryError } from "./errors.ts";

/** A request that is known to fit its message. Sent anyway, one that does not would look like an agent in trouble. */
export function request<T extends DescMessage>(schema: T, init: MessageInitShape<T>): MessageShape<T> {
  try {
    const message = create(schema, init);
    toBinary(schema, message);
    return message;
  } catch (e) {
    throw new PipberryError("invalid", e instanceof Error ? e.message : String(e), { cause: e });
  }
}

/** Numbers do for offsets and sizes as long as they are exact. */
export function int64(v: bigint | number): bigint {
  if (typeof v !== "number") return v;
  if (!Number.isSafeInteger(v)) throw new PipberryError("invalid", `${v} is not a whole number, or too large for one: use a bigint`);
  return BigInt(v);
}

/** Leaves out what is not given. */
export function given<T extends object>(fields: T) {
  return Object.fromEntries(Object.entries(fields).filter(([, v]) => v !== undefined)) as { [K in keyof T]?: NonNullable<T[K]> };
}
