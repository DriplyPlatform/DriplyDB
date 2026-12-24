// PageRead (https://github.com/akarapolb/PageRead, the reader Center Work uses) as a long-running
// process, for the pilot's DocPipe OCR provider (pageread_provider.py).
//
//   node pageread-ocr.mjs <PageRead folder> [engine]        engine: openthai (default), paddle, ...
//
// Protocol on stdin, one page after another: a 4-byte little-endian length, that many bytes of
// JSON {"id"}, then a 4-byte little-endian length and that many bytes of PNG. On stdout, one JSON
// line per page: {"id", "page": PageRead's RecognizeResult} or {"id", "error"}. "ready" is written
// once the engine is loaded. Nothing is logged about the text.

import path from "node:path";
import { pathToFileURL } from "node:url";

const [pagereadDir, engineName = "openthai"] = process.argv.slice(2);
if (!pagereadDir) {
  process.stderr.write("usage: node pageread-ocr.mjs <PageRead folder> [engine]\n");
  process.exit(2);
}
const pageread = await import(pathToFileURL(path.join(pagereadDir, "dist", "node", "index.js")).href);
const engine = await pageread.createEngine(engineName);
process.stdout.write("ready\n");

let buffered = Buffer.alloc(0);
let queue = Promise.resolve();

function take() {
  if (buffered.length < 4) return null;
  const headerLength = buffered.readUInt32LE(0);
  if (buffered.length < 8 + headerLength) return null;
  const pngLength = buffered.readUInt32LE(4 + headerLength);
  const end = 8 + headerLength + pngLength;
  if (buffered.length < end) return null;
  const header = JSON.parse(buffered.subarray(4, 4 + headerLength).toString("utf8"));
  const png = new Uint8Array(buffered.subarray(8 + headerLength, end));
  buffered = buffered.subarray(end);
  return { header, png };
}

process.stdin.on("data", (chunk) => {
  buffered = Buffer.concat([buffered, chunk]);
  for (let request = take(); request; request = take()) {
    const { header, png } = request;
    queue = queue.then(async () => {
      try {
        const page = await engine.recognize(await pageread.decodePng(png));
        process.stdout.write(JSON.stringify({ id: header.id, page }) + "\n");
      } catch (err) {
        process.stdout.write(JSON.stringify({ id: header.id, error: err instanceof Error ? err.message : String(err) }) + "\n");
      }
    });
  }
});
process.stdin.on("end", () => queue.then(async () => { await engine.dispose?.(); process.exit(0); }));
