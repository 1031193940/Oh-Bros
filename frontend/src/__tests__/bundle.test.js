import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { expect, it } from "vitest";
it("ships one HTML document with a hash-authorized script and stylesheet below 1 MiB",()=>{
  const folder="../src/oh_bros/assets/ui", file=readFileSync(folder+"/dashboard.html");
  expect(file.byteLength).toBeLessThan(1024*1024);
  const dom=new DOMParser().parseFromString(file.toString("utf8"),"text/html");
  expect(dom.querySelector('script[src],link[href],style[src]')).toBeNull();
  const policy=dom.querySelector('meta[http-equiv="Content-Security-Policy"]').getAttribute("content");
  expect(policy).toContain("default-src 'none'");
  for(const tag of ["script","style"]) {
    const nodes=dom.querySelectorAll(tag);expect(nodes.length).toBe(1);
    const digest=createHash("sha256").update(nodes[0].textContent).digest("base64");
    expect(policy).toContain(tag+"-src 'sha256-"+digest+"'");
  }
});
