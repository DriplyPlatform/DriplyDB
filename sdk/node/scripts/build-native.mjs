// Build the native addon (crates/driply-node) and copy it next to this package as
// driply.<platform>.node, where the loader looks for it.
//
//   node scripts/build-native.mjs           # optimized, the way it would ship (profile "ffi")
//   node scripts/build-native.mjs --debug   # quick unoptimized build for development
//
// The "ffi" profile is release with panic = "unwind": a bug inside DriplyDB then
// becomes an InternalError in JavaScript instead of ending the Node process
// (docs/adr/0007-c-abi.md, decision 7; docs/adr/0012-node-sdk.md).
// Extra arguments after "--" go to cargo (for example "-- --features sqlite").

import { execFileSync } from "node:child_process";
import { copyFileSync, existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const pkg = resolve(here, "..");
const repo = resolve(pkg, "..", "..");

const args = process.argv.slice(2);
const debug = args.includes("--debug");
const dash = args.indexOf("--");
const extra = dash >= 0 ? args.slice(dash + 1) : [];

const profile = debug ? "dev" : "ffi";
const outDir = debug ? "debug" : "ffi";

execFileSync("cargo", ["build", "-p", "driply-node", "--profile", profile, ...extra], { cwd: repo, stdio: "inherit" });

const file = {
  win32: "driply_node.dll",
  darwin: "libdriply_node.dylib",
}[process.platform] ?? "libdriply_node.so";
// Cargo's build folder: target/ unless CARGO_TARGET_DIR or a .cargo/config.toml moves it.
let targetDir = join(repo, "target");
try {
  const meta = execFileSync("cargo", ["metadata", "--format-version", "1", "--no-deps"], { cwd: repo, maxBuffer: 64 * 1024 * 1024 });
  targetDir = JSON.parse(meta.toString()).target_directory;
} catch {
  if (process.env.CARGO_TARGET_DIR) targetDir = resolve(process.env.CARGO_TARGET_DIR);
}
const built = join(targetDir, outDir, file);
if (!existsSync(built)) {
  console.error(`expected ${built} after the build, but it is not there`);
  process.exit(1);
}

// Same naming as src/native.ts platformTriple().
let triple = `${process.platform}-${process.arch}`;
if (process.platform === "win32") triple += "-msvc";
if (process.platform === "linux") triple += process.report?.getReport?.().header?.glibcVersionRuntime ? "-gnu" : "-musl";

const dest = join(pkg, `driply.${triple}.node`);
copyFileSync(built, dest);
console.log(`copied ${built} -> ${dest}`);
