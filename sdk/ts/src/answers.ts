import { Code, type ConnectError } from "@connectrpc/connect";
import { type ErrorCode, PipberryError } from "./errors.ts";
import { Result } from "./gen/pipberry/v1/log_pb.ts";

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
    case Code.Internal:
      return true;
    default:
      return false;
  }
}

/**
 * How many milliseconds an agent wants to be spared by a token that is over its
 * limit, or 0 if the error is about something else. Nothing was carried out then.
 */
export function comeBack({ code, metadata }: ConnectError): number {
  const seconds = code === Code.ResourceExhausted ? Number(metadata.get("Retry-After")) : 0;
  return seconds > 0 ? seconds * 1000 : 0;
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
    case Code.ResourceExhausted:
      return comeBack(e) ? "over_limit" : "unavailable";
    case Code.Unavailable:
    case Code.DeadlineExceeded:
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

/** The error of an answer that turns a request down for good, or nothing. */
export function refusal({ result, reason }: { result: Result; reason: string }): PipberryError | undefined {
  switch (result) {
    case Result.TOPIC_NOT_FOUND:
      return new PipberryError("topic_not_found", reason);
    case Result.INVALID_REQUEST:
      return new PipberryError("invalid", reason);
    case Result.OFFSET_OUT_OF_RANGE:
      return new PipberryError("offset_out_of_range", reason);
    default:
      return undefined;
  }
}

/** Why an answer leaves the request to be repeated, or nothing. */
export function unsettled(answer: { result: Result; reason: string }): PipberryError | undefined {
  if (answer.result === Result.OK || answer.result === Result.OFFSET_CONFLICT || refusal(answer)) return undefined;
  return new PipberryError(answer.result === Result.UNAVAILABLE ? "unavailable" : "unknown_result", answer.reason);
}
