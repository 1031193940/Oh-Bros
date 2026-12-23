import { createHash } from "node:crypto";
import { defineConfig } from "vitest/config";
import { viteSingleFile } from "vite-plugin-singlefile";

export default defineConfig({
  esbuild: { supported: { "template-literal": false } },
  build: { modulePreload: false, outDir: "../src/oh_bros/assets/ui", emptyOutDir: false, rollupOptions: { input: "dashboard.html" } },
  plugins: [viteSingleFile(), { name: "dashboard-csp", enforce: "post", generateBundle: { order: "post", handler(_, bundle) {
    const asset = bundle["dashboard.html"];
    if (asset?.type !== "asset") throw Error("Missing dashboard.html");
    const html = String(asset.source);
    const hashes = (tag: string) => Array.from(html.matchAll(new RegExp("<" + tag + "[^>]*>([\\s\\S]*?)</" + tag + ">", "g")), match => "'sha256-" + createHash("sha256").update(match[1]).digest("base64") + "'").join(" ");
    asset.source = html.replace("<head>", `<head><meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src ${hashes("script")}; style-src ${hashes("style")}">`);
  } } }],
  test: {
    environment: "jsdom",
    include: ["src/__tests__/**/*.{ts,tsx,js}", "src/**/*.spec.{ts,tsx}"],
    maxWorkers: 2,
    testTimeout: 15000
  }
});
