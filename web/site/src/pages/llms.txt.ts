import { getCollection } from "astro:content";
import type { APIRoute } from "astro";
import { base, origin } from "../address.ts";
import { sidebar } from "../sidebar.ts";

/** What there is to read, for programs that read. */
export const GET: APIRoute = async () => {
  const pages = new Map((await getCollection("docs")).map((p) => [p.id, p.data]));
  const line = (slug: string) => `- [${pages.get(slug)?.title}](${origin}${base}${slug}.md): ${pages.get(slug)?.description}`;
  const text = sidebar.map((e) => {
    if (typeof e === "string") return line(e);
    if ("slug" in e) return line(e.slug);
    const items = "items" in e ? e.items.flatMap((i) => (typeof i === "object" && "slug" in i ? [line(i.slug)] : [])) : [];
    return `\n## ${e.label}\n\n${items.join("\n")}\n`;
  });
  return new Response(`# Pipberry\n\n> A distributed log that keeps its records and its metadata in object storage.\n${text.join("\n")}\n`);
};
