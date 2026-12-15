# Thai keyword search: how words are cut, and what it finds

Measured 16 December 2026 on branch `claude/search-for-agents-f2c2c1`. Reproduce with:

```
cargo test -p driply-search --test thai -- --nocapture
cargo test -p driply-search --features tantivy --test thai -- --nocapture
```

## The problem

Thai is written without spaces between words. The first version of `driply-search` cut text
into runs of letters and digits, so a whole Thai phrase became one "word": `กฎหมายแรงงาน` could
only be found by typing exactly `กฎหมายแรงงาน`. It also broke words at tone marks (`่ ้ ๊ ๋`),
which Unicode does not count as letters. Thai digits (`๒๕๖๗`) never matched Arabic digits
(`2567`).

## What was built

Words are cut with ICU4X's word segmenter (Unicode's rules, UAX #29, plus a dictionary for
Thai, Lao, Khmer and Burmese). It is pure Rust (crate `icu_segmenter` 2.4, Unicode-3.0
licence), so the build still needs no C compiler. Then:

- each piece is split again at anything that is not a letter, digit or combining mark;
- lower case;
- Thai digits `๐-๙` and full-width digits `０-９` become `0-9`;
- words longer than 40 characters are dropped.

The same function (`driply_search::analyze` / `tokenize`) is used for documents and queries, by
the built-in index, by Tantivy (registered as the tokenizer `driply_v2`), by `HashEmbedder`,
and by memory recall (`driply-memory`). An index written by the first version is refilled
automatically (its configuration fingerprint changed from `v1` to `v2`).

## How the test set was built

Written by hand for this test (file `crates/driply-search/tests/thai.rs`); no text is copied from
a real document:

- **30 documents**: 25 short Thai texts in the style of laws, government notices and agency
  guidance (personal data protection, labour protection, revenue code, VAT, ID cards,
  elections, procurement, administrative court, drink driving, leases, financial statements,
  FDA, vaccines, ISO 27001, cybersecurity act, electricity tariffs, building permits,
  social security, KYC, high-speed rail, passports, forest reserves, a university programme,
  a municipal smoke notice), two of them mixing Thai and English terms (`API`, `HTTPS`,
  `OAuth 2.0`, `PM2.5`, `e-GP`, `TFRS`, `KYC`), and 3 English ones.
- **45 queries**, written the way a person would type them, each with its relevant
  document(s) chosen when it was written, before anything was measured. They test:
  a word that sits inside a longer compound in the document (`บัตรประชาชน` against
  `บัตรประจำตัวประชาชน`, `ค่าไฟ` against `ค่าไฟฟ้า`, `ป่าสงวน` against `ป่าสงวนแห่งชาติ`),
  Arabic digits in the query against Thai digits in the document (`ภ.พ.30`, `2568`,
  `220 กิโลเมตร`, `หลักสูตร 2567`), place names (`ศรีสะเกษ`, `เชียงใหม่`), transliterated words
  (`ดิจิทัล`), English acronyms inside Thai text, and plain English.

Measures: **recall@5**, the share of relevant documents that appear in the first five results;
**first hit relevant**, the share of queries whose first result is relevant. Ranking is BM25
(k1 1.2, b 0.75), the same formula as the built-in index.

## Results

Five ways of cutting words, same documents, same queries, same BM25:

| Cutting words | recall@5 | first hit relevant | queries missing a relevant document |
|---|---|---|---|
| runs of letters (first version) | 40% | 40% | 27 of 45, every Thai query except the digit ones |
| overlapping pairs of Thai characters only | 55% | 49% | 20 of 45 |
| ICU4X LSTM model | 94% | 93% | `ศรีสะเกษ`, `จดทะเบียน อสังหาริมทรัพย์`, `หมอกควัน` |
| **ICU4X dictionary (built)** | **100%** | **98%** | none |
| dictionary words plus character pairs | 100% | 93% | none |

Through the whole pipeline (documents written with `put_document`, indexed, searched, re-checked):

| Index | recall@5 | first hit relevant |
|---|---|---|
| built-in keyword index | 100% | 98% |
| Tantivy | 100% | 98% (same test, `--features tantivy`) |

## Reading the results

- The dictionary is clearly better than the first version on Thai and changes nothing for
  English (a unit test checks that Latin text is cut exactly as before).
- Character pairs were tried because a dictionary can cut a short query differently from the
  same words inside a long sentence, and cannot know every name. On this set that never
  happened, and adding pairs only made the first result worse (the pairs of common syllables
  match many documents). Pairs alone were poor. So the dictionary alone is built; the other
  ways stay available through `analyze_with` for measuring again on real queries.
- ICU4X's LSTM model missed a place name and two compounds the dictionary handles.

## Limits of this measurement

- 30 documents and 45 queries, written by one person (the implementer) who knew how the
  segmenter works. It shows the approach works on typical government wording; it is not a
  benchmark. Real queries from users, and real documents from DocPipe, should be measured
  when they exist.
- Spelling mistakes, Thai abbreviations written without dots (`พศ` against `พ.ศ.`), and
  words the dictionary does not know were not tested.
- No stemming or synonyms in either language (`ลูกจ้าง` does not find `พนักงาน`); that is what the
  vector side of hybrid search is for.
- The dictionary is the one compiled into ICU4X 2.4. It cannot be extended by the application
  today.
