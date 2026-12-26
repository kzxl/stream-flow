// Zero-dependency bundle size guard: measures the runtime JS of src/*.ts (types erased,
// comments/whitespace stripped) and fails if the gzip size exceeds LIMIT.
import { readdirSync, readFileSync } from "node:fs";
import * as nodeModule from "node:module";
import { gzipSync } from "node:zlib";

const LIMIT = 4096;
const dir = new URL("../src/", import.meta.url);

// Prefer Node's built-in type stripper; fall back to a regex approximation on older runtimes.
const eraseTypes = typeof nodeModule.stripTypeScriptTypes === "function"
  ? src => nodeModule.stripTypeScriptTypes(src, { mode: "strip" })
  : src =>
    src
      .replace(/^\s*(?:import|export) type[\s\S]*?;\s*$/gm, "")
      .replace(/^export interface \w+[^{]*\{[\s\S]*?^\}\s*$/gm, "")
      .replace(/^export type [\s\S]*?;\s*$/gm, "");

const minify = src =>
  src
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .split(/\r?\n/)
    .map(l => l.replace(/^\s*\/\/.*$/, "").replace(/\s+\/\/ .*$/, "").replace(/[ \t]{2,}/g, " ").trim())
    .filter(Boolean)
    .join("\n");

const files = readdirSync(dir).filter(f => f.endsWith(".ts")).sort();
const code = files.map(f => minify(eraseTypes(readFileSync(new URL(f, dir), "utf8")))).join("\n");
const raw = Buffer.byteLength(code);
const gz = gzipSync(code, { level: 9 }).length;

console.log(`files: ${files.join(", ")}`);
console.log(`types erased via: ${typeof nodeModule.stripTypeScriptTypes === "function" ? "node:module stripTypeScriptTypes" : "regex fallback"}`);
console.log(`raw (stripped): ${raw} B`);
console.log(`gzip: ${gz} B / limit ${LIMIT} B`);
if (gz > LIMIT) {
  console.error(`FAIL: gzip size ${gz} B exceeds ${LIMIT} B`);
  process.exit(1);
}
console.log("OK");
