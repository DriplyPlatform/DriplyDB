// Shared by the tests: the package as built (dist/), and fresh temporary databases.
// Run `npm run build` and `npm run build:native` (or `-- --debug`) first.

import { mkdtempSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after } from "node:test";

const require = createRequire(import.meta.url);
export const driply = require("../dist/index.js");

const dirs = [];
after(() => {
  for (const d of dirs) rmSync(d, { recursive: true, force: true });
});

/** A path for a new database file in a fresh temporary folder. */
export function tempPath(name = "test.drip") {
  const dir = mkdtempSync(join(tmpdir(), "driply-node-"));
  dirs.push(dir);
  return join(dir, name);
}

/** A new database; `nosync` keeps the tests fast (durability is not what they test). */
export async function fresh(options = {}) {
  return driply.open(tempPath(), { durability: "nosync", ...options });
}

/** Expect `promise` to reject with a DriplyError of `code`. Returns the error. */
export async function rejectsWith(promise, code, messagePart) {
  try {
    await promise;
  } catch (e) {
    if (!(e instanceof driply.DriplyError)) throw new Error(`expected a DriplyError (${code}), got ${e?.stack ?? e}`);
    if (e.code !== code) throw new Error(`expected code ${code}, got ${e.code}: ${e.message}`);
    if (messagePart && !e.message.includes(messagePart)) {
      throw new Error(`expected the message to contain ${JSON.stringify(messagePart)}, got: ${e.message}`);
    }
    return e;
  }
  throw new Error(`expected a ${code} error, but the call succeeded`);
}
