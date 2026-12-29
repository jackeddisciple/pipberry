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
  | "over_limit"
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
