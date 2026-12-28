import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { APIRoute } from "astro";
import { root } from "../docs.ts";

export const GET: APIRoute = () => new Response(readFileSync(join(root, "assets/pipberry-logo-files/pipberry-icon-on-dark.svg")), { headers: { "Content-Type": "image/svg+xml" } });
