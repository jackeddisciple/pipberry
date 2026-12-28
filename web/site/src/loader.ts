import { readFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { pathToFileURL } from "node:url";
import type { Loader } from "astro/loaders";
import { files, page, repo, root } from "./docs.ts";

/** The pages of the site are the docs of the repository. */
export function repositoryDocs(): Loader {
  return {
    name: "repository-docs",
    async load(context) {
      const read = async (file: string) => {
        const path = join(root, file);
        const { id, title, description, body, wide } = page(file, await readFile(path, "utf8"));
        // The changelog has all of it already, and a search is for the docs.
        const old = file.startsWith("docs/releases/") && { pagefind: false };
        const data = await context.parseData({
          id,
          data: { title, description, editUrl: `${repo}/edit/main/${file}`, ...(wide && { tableOfContents: false }), ...old },
          filePath: path,
        });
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
