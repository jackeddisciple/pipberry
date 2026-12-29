import { create, type DescMessage, type MessageInitShape, type MessageShape, toBinary } from "@bufbuild/protobuf";
import { Code, type ConnectError } from "@connectrpc/connect";

/**
 * What went wrong. A record that failed with `unknown_result` may have been
 * written. One that failed with anything else was not.
 */
export type ErrorCode =
  | "unknown_result"
  | "not_sent"
  | "closed"
  | "out_of_order_sequence"
  | "unknown_producer"
  | "invalid"
  | "topic_not_found"
  | "topic_exists"
  | "offset_out_of_range"
  | "offset_conflict"
  | "conflict"
  | "not_owner"
  | "unauthenticated"
  | "permission_denied"
  | "unavailable"
  | "unexpected";

/** Every error this package throws, except the reason of a signal, which is thrown as it is. */
export class PipberryError extends Error {
  readonly code: ErrorCode;

  constructor(code: ErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "PipberryError";
    this.code = code;
  }
}

/**
 * Whether the request may or may not have been carried out, or was turned away
 * before an agent looked at it.
 */
export function retryable({ code }: ConnectError): boolean {
  switch (code) {
    case Code.Canceled:
    case Code.Unavailable:
    case Code.Unknown:
    case Code.DeadlineExceeded:
    case Code.ResourceExhausted:
    case Code.Aborted:
    case Code.Internal:
      return true;
    default:
      return false;
  }
}

function codeOf(e: ConnectError): ErrorCode {
  switch (e.code) {
    case Code.NotFound:
      return "topic_not_found";
    case Code.AlreadyExists:
      return "topic_exists";
    case Code.InvalidArgument:
      return "invalid";
    case Code.Aborted:
      return "conflict";
    case Code.Unauthenticated:
      return "unauthenticated";
    case Code.PermissionDenied:
      return "permission_denied";
    case Code.Unavailable:
    case Code.DeadlineExceeded:
    case Code.ResourceExhausted:
    case Code.Canceled:
      return "unavailable";
    case Code.Unknown:
      // An agent says so of a change it cannot tell the outcome of. Without an
      // agent it is fetch that failed, and why is in the cause.
      return e.cause === undefined ? "unknown_result" : "unavailable";
    default:
      return "unexpected";
  }
}

export const failure = (e: ConnectError, before = ""): PipberryError => new PipberryError(codeOf(e), before + e.rawMessage, { cause: e });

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
