/** What a playground says of itself at /status. */
export interface Status {
  tokens: number;
  left: number;
}

/** Where one is open to everybody, or nothing if the docs name none. */
export const openAt = (docs: string): string => /\bOne is open to everybody at <(https:\/\/[^\s>/]+)>/.exec(docs)?.[1] ?? "";

export function line(status: Status | undefined): string {
  if (!status) return "Not answering right now";
  if (status.left === 0) return `Open, but all ${status.tokens} tokens of today are gone. There are more after midnight UTC`;
  return `Open, with ${status.left} of ${status.left + status.tokens} tokens left until midnight UTC`;
}
