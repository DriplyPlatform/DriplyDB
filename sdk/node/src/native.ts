// Finding and loading the native addon (crates/driply-node), and reading what its
// promises resolve with. Nothing here is part of the public API.

import { existsSync } from "node:fs";
import { join } from "node:path";
import { AddonNotFoundError, errorFor } from "./errors";
import { decode, type Value } from "./wire";

/** A call's result as the addon gives it: a status byte, then the result or a message. */
type Envelope = Uint8Array;

export interface NativeDb {
  call(op: string, args: Uint8Array): Promise<Envelope>;
  info(): Promise<Envelope>;
  backup(dest: string, mode: number, key: Uint8Array | null | undefined): Promise<Envelope>;
  begin(idleTimeoutMs: number): Promise<NativeTxn | Envelope>;
  close(): Promise<Envelope>;
  readonly closed: boolean;
  openSearch(config: Uint8Array): Promise<NativeSearch | Envelope>;
}

export interface NativeSearch {
  call(op: string, args: Uint8Array): Promise<Envelope>;
  close(): void;
  readonly closed: boolean;
}

export interface NativeTxn {
  call(op: string, args: Uint8Array): Promise<Envelope>;
  commit(): Promise<Envelope>;
  abort(): Promise<Envelope>;
}

export interface Binding {
  version(): string;
  open(path: string, options: Uint8Array, keyKind: number, key: Uint8Array | null | undefined): Promise<NativeDb | Envelope>;
}

/** The npm platform suffix for this process, following the napi-rs convention. */
export function platformTriple(): string {
  const { platform, arch } = process;
  if (platform === "win32") return `win32-${arch}-msvc`;
  if (platform === "linux") {
    // glibcVersionRuntime is present on glibc systems and absent on musl (Alpine).
    const report = (process.report?.getReport?.() ?? {}) as { header?: { glibcVersionRuntime?: string } };
    return `linux-${arch}-${report.header?.glibcVersionRuntime ? "gnu" : "musl"}`;
  }
  return `${platform}-${arch}`;
}

/** Platforms a prebuilt addon is planned for (sdk/node/npm). */
export const PREBUILT = ["win32-x64-msvc", "linux-x64-gnu", "darwin-arm64"];

let loaded: Binding | undefined;

/**
 * Load the addon, trying in order:
 * 1. the file named by the DRIPLY_NODE_ADDON environment variable;
 * 2. `driply.<platform>.node` next to this package (a local build: `npm run build:native`);
 * 3. the per-platform npm package `@driply/node-<platform>` (how a published package would ship it).
 */
export function binding(): Binding {
  if (loaded) return loaded;
  const triple = platformTriple();
  const tried: string[] = [];
  const candidates: string[] = [];
  const fromEnv = process.env.DRIPLY_NODE_ADDON;
  if (fromEnv) candidates.push(fromEnv);
  candidates.push(join(__dirname, "..", `driply.${triple}.node`));
  for (const file of candidates) {
    if (!existsSync(file)) {
      tried.push(`${file} (not found)`);
      continue;
    }
    try {
      loaded = require(file) as Binding;
      return loaded;
    } catch (e) {
      tried.push(`${file} (${(e as Error).message})`);
    }
  }
  const pkg = `@driply/node-${triple}`;
  try {
    loaded = require(pkg) as Binding;
    return loaded;
  } catch (e) {
    tried.push(`${pkg} (${(e as Error).message.split("\n")[0]})`);
  }
  const hint = PREBUILT.includes(triple)
    ? "Build it with `npm run build:native` in sdk/node, or install the platform package."
    : `No prebuilt addon is planned for ${triple} (only ${PREBUILT.join(", ")}); build it from source with \`npm run build:native\`.`;
  throw new AddonNotFoundError(`the DriplyDB native addon could not be loaded. ${hint} Tried: ${tried.join("; ")}`);
}

const utf8 = new TextDecoder();

/** Unwrap an envelope: the decoded value, or the matching DriplyError thrown. */
export function unwrap(env: Envelope): Value {
  const status = env[0];
  if (status === 0) return decode(env, 1);
  throw errorFor(status ?? 99, utf8.decode(env.subarray(1)));
}

/** For `open` and `begin`: the created object, or the error its envelope carries. */
export function created<T extends object>(out: T | Envelope): T {
  if (out instanceof Uint8Array) {
    unwrap(out);
    throw errorFor(99, "the native addon reported success without an object");
  }
  return out;
}
