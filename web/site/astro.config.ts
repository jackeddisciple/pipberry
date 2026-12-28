import react from "@astrojs/react";
import starlight from "@astrojs/starlight";
import { defineConfig } from "astro/config";
import { base, origin, repo } from "./src/address.ts";
import { sidebar } from "./src/sidebar.ts";
import { theme } from "./src/theme.ts";

const part = (name: string) => `./src/parts/${name}.astro`;

export default defineConfig({
  site: origin,
  base,
  trailingSlash: "always",
  integrations: [
    react(),
    starlight({
      title: "Pipberry",
      description: "A log that lives in object storage and nowhere else",
      social: [{ icon: "github", label: "GitHub", href: repo }],
      disable404Route: true,
      head: [
        { tag: "link", attrs: { rel: "apple-touch-icon", href: `${base}apple-touch-icon.png` } },
        { tag: "meta", attrs: { name: "theme-color", content: "#000000" } },
        // In a stylesheet it can come too late, and Chrome gives up on the turn with an error.
        { tag: "style", content: "@media (prefers-reduced-motion: no-preference) { @view-transition { navigation: auto } }" },
        { tag: "meta", attrs: { property: "og:image", content: `${origin}${base}social.png` } },
        { tag: "meta", attrs: { property: "og:image:alt", content: "Pipberry. Your log lives in a bucket. And nowhere else." } },
      ],
      customCss: [
        "@fontsource-variable/inter/opsz.css",
        "@fontsource-variable/geist-mono/index.css",
        "./src/styles/tokens.css",
        "./src/styles/bar.css",
        "./src/styles/docs.css",
        "./src/styles/text.css",
        "./src/styles/outline.css",
      ],
      markdown: { processedDirs: ["../../docs"] },
      sidebar,
      components: {
        Footer: part("Footer"),
        Header: part("Header"),
        Hero: part("Hero"),
        PageTitle: part("PageTitle"),
        Sidebar: part("Sidebar"),
        ThemeProvider: part("ThemeProvider"),
        ThemeSelect: part("ThemeSelect"),
      },
      expressiveCode: {
        themes: [theme],
        useStarlightDarkModeSwitch: false,
        useStarlightUiThemeColors: false,
        defaultProps: { frame: "none" },
        styleOverrides: {
          borderRadius: "0.875rem",
          borderColor: "var(--line)",
          codeFontFamily: "var(--mono)",
          codeFontSize: "0.8125rem",
          codeLineHeight: "1.75",
          codePaddingInline: "1.25rem",
          codePaddingBlock: "1rem",
          uiFontFamily: "var(--sans)",
          frames: {
            shadowColor: "transparent",
            inlineButtonForeground: "#f5f5f7",
            tooltipSuccessBackground: "#2c2c30",
            tooltipSuccessForeground: "#ffffff",
          },
        },
      },
    }),
  ],
});
