import { copyFile } from "node:fs/promises";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig } from "vitepress";

const installationSource = fileURLToPath(
  new URL("../installation.md", import.meta.url),
);
const cliSource = fileURLToPath(
  new URL("../cli.md", import.meta.url),
);
const siteBase = process.env.CF_PAGES === "1" ? "/" : "/dlgt/";

export default defineConfig({
  title: "dlgt",
  description: "Let agents delegate to the competition.",
  base: siteBase,
  cleanUrls: true,
  lastUpdated: true,
  sitemap: { hostname: "https://combinatrix.ai/dlgt/" },
  async buildEnd(siteConfig) {
    await Promise.all([
      copyFile(
        installationSource,
        resolve(siteConfig.outDir, "installation.md"),
      ),
      copyFile(
        cliSource,
        resolve(siteConfig.outDir, "cli.md"),
      ),
    ]);
  },
  head: [
    ["meta", { name: "theme-color", content: "#f04b23" }],
    ["meta", { property: "og:title", content: "dlgt" }],
    ["meta", { property: "og:description", content: "Let agents delegate to the competition." }],
    ["meta", { property: "og:image", content: "https://combinatrix.ai/dlgt/delegate-to-the-competition.jpg" }],
  ],
  themeConfig: {
    logo: "/mark.svg",
    siteTitle: "dlgt",
    nav: [
      { text: "Quick Start", link: "/#quick-start" },
      { text: "Harnesses", link: "/#harnesses" },
      { text: "Installation", link: "/installation" },
      { text: "CLI", link: "/cli" },
      { text: "Design", link: "/design" },
      { text: "GitHub", link: "https://github.com/combinatrix-ai/dlgt" },
    ],
    sidebar: [
      { text: "Start", items: [
        { text: "Why dlgt", link: "/" },
        { text: "Installation", link: "/installation" },
        { text: "CLI reference", link: "/cli" },
      ] },
      { text: "Internals", items: [
        { text: "Design", link: "/design" },
        { text: "Local RPC", link: "/rpc" },
        { text: "Orchestrator landscape", link: "/orchestrator-landscape" },
      ] },
    ],
    socialLinks: [{ icon: "github", link: "https://github.com/combinatrix-ai/dlgt" }],
    search: { provider: "local" },
    footer: { message: "One bridge. Codex, Claude, and ACP agents.", copyright: "Released under the MIT License." },
  },
});
