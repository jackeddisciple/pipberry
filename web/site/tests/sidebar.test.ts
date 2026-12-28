import { expect, it } from "vitest";
import { files, slug } from "../src/docs.ts";
import { slugs } from "../src/sidebar.ts";

it("leads to every page once", () => {
  const listed = slugs();
  expect(listed.filter((s, i) => listed.indexOf(s) !== i)).toEqual([]);
  expect(
    files()
      .map(slug)
      .filter((s) => !listed.includes(s)),
  ).toEqual([]);
});
