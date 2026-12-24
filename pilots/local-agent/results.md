# Local agent pilot: first run, 24 December 2026

Windows 11, one laptop, CPU only, nothing on the network after the models were downloaded.
Driply 0.2.0-alpha at `9db8b2e` (Python SDK, C ABI 1.2, redb backend, durable writes, no
encryption). DocPipe at `88cc813`, PageRead 0.4.0 (`b4bd007`), bge-m3 int8 through fastembed 7.8.2.

## Documents

| file | source | pages | read by OCR | chunks | DocPipe time |
|---|---|---|---|---|---|
| `pdpa-2019-en.pdf` | Thai PDPA 2019, unofficial English translation | 35 | 0 | 77 | 314 s |
| `tem-feb-2025-en.pdf` | World Bank, Thailand Economic Monitor, Feb 2025 (CC BY 3.0 IGO) | 72 | 4 | 134 | 260 s |
| `tem-feb-2025-th.pdf` | the same report in Thai | 17 | 1 | 26 | 48 s |
| `th-notice.png`, `en-notice.png`, `en-notice-sideways.png`, `mix-memo.png` | PageRead's test pages (made up) | 1 each | all | 1 each | 2–8 s each |

The first PDF's time includes loading Docling and downloading its models (506 MB).

- **OCR (PageRead `openthai`)** matched PageRead's reference text on the Thai and English
  notices. It turned the sideways page upright, and misread one word on the mixed memo
  ("Mermo" for "Memo").
- **DocPipe's paragraph joining** works on PageRead's lines unchanged: PageRead gives lines,
  words and boxes in the shape DocPipe's OpenThai mapping expects.
- **Noise:** the rotated "Public Disclosure Authorized" watermark on the World Bank covers is
  read as garbage ("Dyblic DisclosUre").
- **Images:** one picture in a PDF could not be cut out (a PyMuPDF alpha-channel error). It was
  logged and skipped, and the document went through.

## Loading into Driply

- **Load time:** 241 chunks in 3 min 19 s, nearly all of it embedding on the CPU (about 1.2 chunks/s).
- **Rerun:** loading again took 1.9 s and embedded nothing (vectors are kept beside DocPipe's
  files; ingest events have content-hash ids, so no duplicates).
- **Size:** the database is 4.5 MB, plus its two search-index folders: 5.3 MB in all for 241
  chunks with 1,024-number vectors.

## Search quality (`eval.py`, `questions.json`)

21 questions:
- 14 that share words with the passage;
- 7 harder ones: paraphrases with no shared keywords, and Thai questions whose answer exists only
  in the English PDPA.

| mode | right file first | right file in top 5 | expected words in that passage | average search time |
|---|---|---|---|---|
| words only | 18/21 | 19/21 | 17/21 | 0.5 ms |
| meaning only (bge-m3) | 18/21 | 21/21 | 21/21 | 1.6 ms |
| both, fused by rank | **20/21** | **21/21** | 19/21 | 1.6 ms |

- **Word search** fails exactly where expected: a Thai question about the English-only law.
- **Meaning-only search** gets every question into the top 5, but ranks some lower.
- **Fused search** is best on rank. Its one miss on "right file first" is the household-debt
  paraphrase: the English report's passage came second, after the Thai report's.
- **A full `ask`** takes about 6 s. Nearly all of that is loading the embedding model in a new
  process for the one question; the search itself takes 3 ms.

## What worked without changes

Search documents and the change feed, keyword search on Thai, hybrid fusion, memories with recall,
tasks with leases and fencing tokens, checkpoints, streams with idempotent ids, transactions, and
indexes kept beside the database and caught up on open.

## Problems found

1. **Stream names reject dots.** Names must match `[A-Za-z_][A-Za-z0-9_]*`, so `pilot.ingest` is
   refused. That's fine, but it is not in `docs/using-driply.md`.
2. **Chunk offsets are bytes, not characters.** Search-document chunk offsets are UTF-8 bytes;
   DocPipe's are code points. For Thai text this matters (3 bytes per character). The bridge
   avoids it with one search document per chunk; anyone loading whole documents must convert.
3. **Hits lack the passage that matched.** A keyword-only hit has no chunk, so a citation needs a
   document per passage. Worth a note in the guide, or a keyword chunk position later.
4. **The model reloads for every question.** The agent embeds each question in a new process. A
   long-running agent should keep the model loaded; a Driply-side embedder is not planned.
5. **The shared build folder is fragile.** `C:\cargo-target\driply` was deleted by something
   outside the pilot mid-run. The Python SDK then failed with a clear "not a file" error, and was
   fixed by rebuilding into a folder of its own.

## Not tested yet

Encryption at rest, backups of the pilot database, more than one agent process at once (lease
conflicts), documents over 100 pages, and scanned PDFs of real Thai government documents (none of
the public candidates downloaded).
