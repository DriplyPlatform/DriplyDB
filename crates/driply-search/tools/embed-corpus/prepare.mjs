// node prepare.mjs <raw-dir> <out-dir>
//
// Turns the Wikipedia pages fetched from the Hugging Face datasets-server (files
// th_*.json and en_*.json, 100 rows each, see docs/bench/search-real-embeddings.md)
// into:
//   corpus.jsonl  one chunk per line {"id","lang","text"}: up to 6 chunks of about
//                 600 characters per article, cut at a sentence or space when possible
//   queries.jsonl one query per line {"id","lang","text"}: article titles of every 7th
//                 article and the first sentence of every 11th (question-like and
//                 passage-like queries)
// Nothing here is committed: the text is CC BY-SA and only used locally to measure.
import fs from "node:fs";
import path from "node:path";

const [rawDir, outDir] = process.argv.slice(2);
const files = fs.readdirSync(rawDir).filter((f) => /^(th|en)_\d+\.json$/.test(f)).sort();
const corpus = [];
const queries = [];
let article = 0;
for (const f of files) {
  const lang = f.slice(0, 2);
  let data;
  try { data = JSON.parse(fs.readFileSync(path.join(rawDir, f), "utf8")); } catch { continue; }
  for (const { row } of data.rows ?? []) {
    const text = row.text.replace(/\s+/g, " ").trim();
    if (text.length < 200) continue;
    article++;
    let start = 0;
    for (let c = 0; c < 6 && start < text.length; c++) {
      let end = Math.min(start + 600, text.length);
      if (end < text.length) {
        const cut = Math.max(text.lastIndexOf(". ", end), text.lastIndexOf(" ", end));
        if (cut > start + 300) end = cut + 1;
      }
      const piece = text.slice(start, end).trim();
      if (piece.length >= 80) corpus.push({ id: `${lang}-${row.id}-${c}`, lang, text: piece });
      start = end;
    }
    if (article % 7 === 0) queries.push({ id: `t-${lang}-${row.id}`, lang, text: row.title });
    if (article % 11 === 0) {
      const first = text.split(/(?<=[.!?])\s|\s{2,}/)[0].slice(0, 200);
      queries.push({ id: `s-${lang}-${row.id}`, lang, text: first });
    }
  }
}
fs.mkdirSync(outDir, { recursive: true });
fs.writeFileSync(path.join(outDir, "corpus.jsonl"), corpus.map((x) => JSON.stringify(x)).join("\n") + "\n");
fs.writeFileSync(path.join(outDir, "queries.jsonl"), queries.map((x) => JSON.stringify(x)).join("\n") + "\n");
const count = (xs, l) => xs.filter((x) => x.lang === l).length;
console.log(`articles ${article}, chunks ${corpus.length} (th ${count(corpus, "th")}, en ${count(corpus, "en")}), queries ${queries.length} (th ${count(queries, "th")}, en ${count(queries, "en")})`);
