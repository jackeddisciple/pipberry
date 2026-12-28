import starlight from "@astrojs/starlight";
import { defineConfig } from "astro/config";
import { repo } from "./src/docs.ts";
import { sidebar } from "./src/sidebar.ts";

export default defineConfig({
  site: "https://jackeddisciple.github.io",
  base: "/pipberry",
  trailingSlash: "always",
  integrations: [
    starlight({
      title: "Pipberry",
      description: "A log that lives in object storage and nowhere else",
      social: [{ icon: "github", label: "GitHub", href: repo }],
      customCss: ["./src/site.css"],
      markdown: { processedDirs: ["../../docs"] },
      sidebar,
    }),
  ],
});
