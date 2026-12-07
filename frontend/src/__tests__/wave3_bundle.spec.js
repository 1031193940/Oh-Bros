import { readFileSync } from "node:fs";
import { expect, it } from "vitest";

it("restricts each executable CSP directive to its single bundled source", () => {
  const html = readFileSync("../src/oh_bros/assets/ui/dashboard.html", "utf8");
  expect(new TextEncoder().encode(html).byteLength).toBeLessThan(1024 * 1024);
  const dom = new DOMParser().parseFromString(html, "text/html");
  const meta = dom.querySelector('meta[http-equiv="Content-Security-Policy" i]');
  const directives = meta?.getAttribute("content")?.split(";").map((line) => line.trim().split(/\s+/)) ?? [];
  const sources = (name) => directives.filter(([key]) => key.toLowerCase() === name).map((row) => row.slice(1));
  expect(sources("default-src")).toEqual([["'none'"]]);
  // bundle.test.js independently recomputes both SHA-256 digests from the actual inline contents.
  for (const tag of ["script", "style"]) {
    expect(sources(tag + "-src")).toEqual([[expect.stringMatching(/^'sha256-[A-Za-z0-9+/]{43}='$/)]]);
  }
});
