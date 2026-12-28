import { join } from "node:path";
import type { APIRoute } from "astro";
import sharp from "sharp";
import { root } from "../docs.ts";

export const GET: APIRoute = async () => {
  const icon = await sharp(join(root, "assets/pipberry-logo-files/pipberry-app-icon.png")).resize(180).png().toBuffer();
  return new Response(new Uint8Array(icon), { headers: { "Content-Type": "image/png" } });
};
