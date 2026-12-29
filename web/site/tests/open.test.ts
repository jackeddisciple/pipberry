import { expect, test } from "vitest";
import { line, openAt } from "../src/open.ts";

test("the docs say where a playground is, or that there is none", () => {
  expect(openAt("Text.\n\nOne is open to everybody at <https://play.example.com>. One of your own takes two commands.\n")).toBe("https://play.example.com");
  expect(openAt("None is open to everybody right now. Or open <http://127.0.0.1:19190>, press the button")).toBe("");
  // A page over https may not ask anybody over http.
  expect(openAt("One is open to everybody at <http://play.example.com>.")).toBe("");
});

test("how a playground is takes one line", () => {
  expect(line({ tokens: 13, left: 187 })).toBe("Open, with 187 of 200 tokens left until midnight UTC");
  expect(line({ tokens: 200, left: 0 })).toBe("Open, but all 200 tokens of today are gone. There are more after midnight UTC");
  expect(line(undefined)).toBe("Not answering right now");
});
