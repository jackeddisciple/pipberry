import { readFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { pathToFileURL } from "node:url";
import { docsLoader } from "@astrojs/starlight/loaders";
import type { Loader } from "astro/loaders";
import { files, page, repo, root } from "./docs.ts";

/** Pages of the site's own, then those that live in the repository's docs. */
export function repositoryDocs(): Loader {
  return {
    name: "repository-docs",
    async load(context) {
      await docsLoader().load(context);
      const read = async (file: string) => {
        const path = join(root, file);
        const { id, title, description, body, wide } = page(file, await readFile(path, "utf8"));
        const data = await context.parseData({ id, data: { title, description, editUrl: `${repo}/edit/main/${file}`, ...(wide && { tableOfContents: false }) }, filePath: path });
        const rendered = await context.renderMarkdown(body, { fileURL: pathToFileURL(path) });
        context.store.set({ id, data, body, filePath: `src/content/docs/${id}.md`, digest: context.generateDigest({ data, body }), rendered });
      };
      const all = files();
      await Promise.all(all.map(read));
      context.watcher?.add(all.map((f) => join(root, f)));
      context.watcher?.on("change", (path) => {
        const file = relative(root, path);
        if (all.includes(file)) read(file).catch((err: Error) => context.logger.error(err.message));
      });
    },
  };
}
