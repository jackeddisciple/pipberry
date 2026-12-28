import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { APIRoute, GetStaticPaths } from "astro";
import { files, root, slug } from "../docs.ts";

/** Every page once more as the Markdown it is made from. */
export const getStaticPaths = (() => files().map((file) => ({ params: { page: slug(file) }, props: { file } }))) satisfies GetStaticPaths;

export const GET: APIRoute<{ file: string }> = ({ props }) => new Response(readFileSync(join(root, props.file)), { headers: { "Content-Type": "text/markdown; charset=utf-8" } });
