//! Keyword index on Tantivy (MIT). BM25 over the document text.
//!
//! Three ways to keep it, chosen by [`Storage`]:
//!
//! * `Plain`: Tantivy's own files under `<dir>/keyword/`, memory-mapped. Every commit
//!   is durable and atomic (Tantivy replaces its `meta.json` in one step), and the
//!   watermark travels in that commit's payload.
//! * `Sealed`: the index lives in memory, and a commit with `persist` writes all of
//!   its files into one sealed snapshot `<dir>/keyword.sealed`. Nothing readable
//!   reaches the disk.
//! * `Memory`: in memory only.
//!
//! The text itself is not stored in the index, and word positions are not recorded,
//! only which words occur in which document and how often.

use crate::bytes::{Reader, Writer};
use crate::part::{doc_key, Candidate, DocInput, Filter, IndexPart, KeywordIndex, PartStats, Watermark};
use crate::snapshot::{self, Storage};
use crate::PUBLIC;
use driply_types::{Error, Result};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};
use tantivy::collector::TopDocs;
use tantivy::directory::{MmapDirectory, RamDirectory};
use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur, Query, TermQuery, TermSetQuery};
use tantivy::schema::{Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, Value as _, STORED, STRING};
use tantivy::{Directory, Index, IndexReader, IndexSettings, IndexWriter, ReloadPolicy, TantivyDocument, Term};

const SNAPSHOT_KIND: &str = "keyword";
const SNAPSHOT_FILE: &str = "keyword.sealed";
const PLAIN_DIR: &str = "keyword";
const META_FILE: &str = "meta.json";
const MANAGED_FILE: &str = ".managed.json";

fn tv(e: impl std::fmt::Display) -> Error {
    Error::Io(format!("keyword index (tantivy): {e}"))
}

fn poisoned<T>(_: T) -> Error {
    Error::Io("a search index lock was poisoned by a panic in another thread".into())
}

#[derive(Clone, Copy)]
struct Fields {
    key: Field,
    collection: Field,
    id: Field,
    revision: Field,
    acl: Field,
    text: Field,
}

fn schema() -> (Schema, Fields) {
    let mut b = Schema::builder();
    let text = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer(crate::text::TOKENIZER)
            .set_index_option(IndexRecordOption::WithFreqs),
    );
    let fields = Fields {
        key: b.add_text_field("key", STRING),
        collection: b.add_text_field("collection", STRING | STORED),
        id: b.add_text_field("id", TextOptions::default().set_stored()),
        revision: b.add_u64_field("revision", STORED),
        acl: b.add_text_field("acl", STRING),
        text: b.add_text_field("text", text),
    };
    (b.build(), fields)
}

fn payload(identity: &str, state: Watermark) -> String {
    let (tag, seq, token) = state.encode();
    format!("{identity}\n{tag} {seq} {token}")
}

/// The state recorded by the last commit, if it was written for this identity.
/// `Ok(None)`: another index's data. A never-committed index is `Watermark::EMPTY`.
fn committed_state(index: &Index, identity: &str) -> Result<Option<Watermark>> {
    let metas = index.load_metas().map_err(tv)?;
    let Some(p) = metas.payload else {
        return Ok(if metas.segments.is_empty() { Some(Watermark::EMPTY) } else { None });
    };
    let Some((found, state)) = p.rsplit_once('\n') else { return Ok(None) };
    if found != identity {
        return Ok(None);
    }
    let mut fields = state.split(' ').map(str::parse::<u64>);
    let parsed = match (fields.next(), fields.next(), fields.next(), fields.next()) {
        (Some(Ok(tag)), Some(Ok(seq)), Some(Ok(token)), None) => {
            u8::try_from(tag).ok().and_then(|tag| Watermark::decode(tag, seq, token))
        }
        _ => None,
    };
    // An unreadable state is treated as an interrupted rebuild: start it again.
    Ok(Some(parsed.unwrap_or(Watermark::Rebuilding)))
}

pub struct TantivyKeywordIndex {
    storage: Storage,
    identity: String,
    index: Index,
    reader: IndexReader,
    writer: Mutex<IndexWriter>,
    /// The in-memory directory, when the index is not on disk in the clear.
    ram: Option<RamDirectory>,
    fields: Fields,
    /// (searchable, durable)
    states: RwLock<(Watermark, Watermark)>,
}

impl TantivyKeywordIndex {
    /// Open the index kept in `storage`, or start an empty one. Data that cannot be
    /// read, has another layout, or was written for another `identity` is discarded:
    /// the index is derived from the database and the worker refills it.
    /// `writer_heap_bytes` bounds the memory used while indexing (at least 15 MB per
    /// indexing thread; Tantivy uses up to 8 threads). With `verify`, plain files on
    /// disk are read in full and their checksums checked before they are trusted.
    pub fn open(storage: Storage, identity: &str, writer_heap_bytes: usize, verify: bool) -> Result<Self> {
        let (schema, fields) = schema();
        let (index, ram, state) = match &storage {
            Storage::Memory => {
                let ram = RamDirectory::create();
                let index = Index::create(ram.clone(), schema, IndexSettings::default()).map_err(tv)?;
                (index, Some(ram), Watermark::EMPTY)
            }
            Storage::Plain { dir, .. } => {
                let path = dir.join(PLAIN_DIR);
                let _ = std::fs::remove_file(dir.join(SNAPSHOT_FILE)); // left by sealed mode
                let existing = Self::open_plain(&path, &schema, identity, verify);
                match existing {
                    Some((index, state)) => (index, None, state),
                    None => {
                        if path.exists() {
                            std::fs::remove_dir_all(&path)?;
                        }
                        std::fs::create_dir_all(&path)?;
                        let index = Index::create_in_dir(&path, schema).map_err(tv)?;
                        (index, None, Watermark::EMPTY)
                    }
                }
            }
            Storage::Sealed { dir, .. } => {
                // Readable index files left from a time this index was kept in the
                // clear must not outlive the switch to sealed storage.
                let plain = dir.join(PLAIN_DIR);
                if plain.exists() {
                    std::fs::remove_dir_all(&plain)?;
                }
                let path = dir.join(SNAPSHOT_FILE);
                let restored = match snapshot::read(&path, SNAPSHOT_KIND, storage.key()) {
                    Ok(Some(body)) => Self::restore(&body, &schema, identity),
                    Ok(None) | Err(Error::Corruption(_)) => None,
                    Err(e) => return Err(e),
                };
                match restored {
                    Some((index, ram, state)) => (index, Some(ram), state),
                    None => {
                        let ram = RamDirectory::create();
                        let index = Index::create(ram.clone(), schema, IndexSettings::default()).map_err(tv)?;
                        (index, Some(ram), Watermark::EMPTY)
                    }
                }
            }
        };
        index.tokenizers().register(crate::text::TOKENIZER, DriplyTokenizer);
        let writer: IndexWriter = index.writer(writer_heap_bytes.max(15_000_000)).map_err(tv)?;
        let reader = index.reader_builder().reload_policy(ReloadPolicy::Manual).try_into().map_err(tv)?;
        Ok(TantivyKeywordIndex {
            storage,
            identity: identity.to_string(),
            index,
            reader,
            writer: Mutex::new(writer),
            ram,
            fields,
            states: RwLock::new((state, state)),
        })
    }

    fn open_plain(path: &Path, schema: &Schema, identity: &str, verify: bool) -> Option<(Index, Watermark)> {
        if !path.join(META_FILE).exists() {
            return None;
        }
        let dir = MmapDirectory::open(path).ok()?;
        let index = Index::open(dir).ok()?;
        if index.schema() != *schema {
            return None;
        }
        let state = committed_state(&index, identity).ok()??;
        // Tantivy keeps a checksum in every file but only checks it when asked. A file
        // damaged on disk could otherwise give wrong results or a panic much later.
        if verify && !index.validate_checksum().is_ok_and(|damaged| damaged.is_empty()) {
            return None;
        }
        Some((index, state))
    }

    /// Rebuild an in-memory index from a sealed snapshot's contents.
    fn restore(body: &[u8], schema: &Schema, identity: &str) -> Option<(Index, RamDirectory, Watermark)> {
        let mut r = Reader::new(body);
        let ram = RamDirectory::create();
        let mut names = Vec::new();
        for _ in 0..r.count(16).ok()? {
            let name = r.str().ok()?;
            let data = r.bytes().ok()?;
            let plain_name = !name.is_empty()
                && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
                && name != MANAGED_FILE;
            if !plain_name {
                return None;
            }
            ram.atomic_write(Path::new(&name), data).ok()?;
            names.push(name);
        }
        if !r.at_end() {
            return None;
        }
        // Tell Tantivy these files are its own, so it removes them once merged away.
        let managed: Vec<String> = names.iter().filter(|n| *n != META_FILE).map(|n| format!("\"{n}\"")).collect();
        ram.atomic_write(Path::new(MANAGED_FILE), format!("[{}]\n", managed.join(",")).as_bytes()).ok()?;
        let index = Index::open(ram.clone()).ok()?;
        if index.schema() != *schema {
            return None;
        }
        let state = committed_state(&index, identity).ok()??;
        Some((index, ram, state))
    }

    /// All files of the last commit, as one byte string. Background merges may replace
    /// files while this reads them; it then starts over.
    fn bundle(&self, ram: &RamDirectory) -> Result<Vec<u8>> {
        let meta_path = Path::new(META_FILE);
        for _ in 0..16 {
            let meta_raw = ram.atomic_read(meta_path).map_err(tv)?;
            let metas = self.index.load_metas().map_err(tv)?;
            let mut files: Vec<(String, Vec<u8>)> = Vec::new();
            let mut complete = true;
            let mut paths: Vec<PathBuf> = metas.list_segment_files().into_iter().collect();
            paths.sort();
            for path in paths {
                match ram.exists(&path) {
                    Ok(false) => continue,
                    Ok(true) => {}
                    Err(_) => {
                        complete = false;
                        break;
                    }
                }
                match ram.open_read(&path).map_err(tv).and_then(|f| f.read_bytes().map_err(tv)) {
                    Ok(data) => files.push((path.to_string_lossy().into_owned(), data.as_slice().to_vec())),
                    Err(_) => {
                        complete = false;
                        break;
                    }
                }
            }
            if !complete || ram.atomic_read(meta_path).map_err(tv)? != meta_raw {
                continue;
            }
            let mut w = Writer::default();
            w.u64(files.len() as u64 + 1);
            w.str(META_FILE);
            w.bytes(&meta_raw);
            for (name, data) in &files {
                w.str(name);
                w.bytes(data);
            }
            return Ok(w.0);
        }
        Err(Error::Io("keyword index kept changing while it was being saved".into()))
    }

    fn commit_locked(&self, writer: &mut IndexWriter, state: Watermark, persist: bool) -> Result<()> {
        let mut prepared = writer.prepare_commit().map_err(tv)?;
        prepared.set_payload(&payload(&self.identity, state));
        prepared.commit().map_err(tv)?;
        self.reader.reload().map_err(tv)?;
        let durable = match (&self.storage, &self.ram) {
            (Storage::Sealed { dir, .. }, Some(ram)) => {
                if persist {
                    snapshot::write(&dir.join(SNAPSHOT_FILE), SNAPSHOT_KIND, &self.bundle(ram)?, &self.storage)?;
                }
                persist
            }
            _ => true,
        };
        let mut states = self.states.write().map_err(poisoned)?;
        states.0 = state;
        if durable {
            states.1 = state;
        }
        Ok(())
    }
}

impl IndexPart for TantivyKeywordIndex {
    fn engine(&self) -> &'static str {
        "tantivy"
    }

    fn upsert(&self, doc: &DocInput<'_>) -> Result<()> {
        let f = self.fields;
        let key = doc_key(doc.collection, doc.id);
        let mut d = TantivyDocument::default();
        d.add_text(f.key, &key);
        d.add_text(f.collection, doc.collection);
        d.add_text(f.id, doc.id);
        d.add_u64(f.revision, doc.revision);
        for principal in doc.acl {
            d.add_text(f.acl, principal);
        }
        d.add_text(f.text, doc.text);
        let writer = self.writer.lock().map_err(poisoned)?;
        writer.delete_term(Term::from_field_text(f.key, &key));
        writer.add_document(d).map_err(tv)?;
        Ok(())
    }

    fn delete(&self, collection: &str, id: &str) -> Result<()> {
        let writer = self.writer.lock().map_err(poisoned)?;
        writer.delete_term(Term::from_field_text(self.fields.key, &doc_key(collection, id)));
        Ok(())
    }

    fn clear(&self) -> Result<()> {
        let mut writer = self.writer.lock().map_err(poisoned)?;
        writer.delete_all_documents().map_err(tv)?;
        self.commit_locked(&mut writer, Watermark::Rebuilding, true)
    }

    fn commit(&self, state: Watermark, persist: bool) -> Result<()> {
        let mut writer = self.writer.lock().map_err(poisoned)?;
        self.commit_locked(&mut writer, state, persist)
    }

    fn state(&self) -> Watermark {
        self.states.read().map(|s| s.0).unwrap_or(Watermark::Rebuilding)
    }

    fn durable_state(&self) -> Watermark {
        self.states.read().map(|s| s.1).unwrap_or(Watermark::Rebuilding)
    }

    fn persist_is_cheap(&self) -> bool {
        !matches!(self.storage, Storage::Sealed { .. })
    }

    fn stats(&self) -> PartStats {
        let docs = self.reader.searcher().num_docs();
        let disk_bytes = match &self.storage {
            Storage::Memory => 0,
            Storage::Plain { dir, .. } => snapshot::dir_len(&dir.join(PLAIN_DIR)),
            Storage::Sealed { dir, .. } => snapshot::file_len(&dir.join(SNAPSHOT_FILE)),
        };
        PartStats { docs, entries: docs, disk_bytes }
    }
}

impl KeywordIndex for TantivyKeywordIndex {
    fn search(&self, text: &str, filter: &Filter<'_>, limit: usize) -> Result<Vec<Candidate>> {
        let f = self.fields;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // The caller's text is only ever split into words. It is never parsed as a
        // query, so it cannot name fields or reach the ACL terms.
        let mut analyzer = self.index.tokenizer_for_field(f.text).map_err(tv)?;
        let mut words = BTreeSet::new();
        let mut stream = analyzer.token_stream(text);
        while stream.advance() {
            words.insert(stream.token().text.clone());
        }
        if words.is_empty() {
            return Ok(Vec::new());
        }
        let any_word: Vec<Box<dyn Query>> = words
            .iter()
            .map(|w| {
                Box::new(TermQuery::new(Term::from_field_text(f.text, w), IndexRecordOption::WithFreqs))
                    as Box<dyn Query>
            })
            .collect();
        // Filters must match but add nothing to the score.
        let must_be_one_of = |field: Field, values: &mut dyn Iterator<Item = &str>| -> (Occur, Box<dyn Query>) {
            let terms: Vec<Term> = values.map(|v| Term::from_field_text(field, v)).collect();
            (Occur::Must, Box::new(ConstScoreQuery::new(Box::new(TermSetQuery::new(terms)), 0.0)))
        };
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![
            (Occur::Must, Box::new(BooleanQuery::union(any_word))),
            must_be_one_of(f.collection, &mut filter.collections.iter().map(String::as_str)),
        ];
        if let Some(principals) = filter.principals {
            clauses.push(must_be_one_of(f.acl, &mut principals.iter().map(String::as_str).chain([PUBLIC])));
        }
        let searcher = self.reader.searcher();
        let top =
            searcher.search(&BooleanQuery::new(clauses), &TopDocs::with_limit(limit).order_by_score()).map_err(tv)?;
        let mut out = Vec::with_capacity(top.len());
        for (score, address) in top {
            let doc: TantivyDocument = searcher.doc(address).map_err(tv)?;
            let text_of = |field: Field| doc.get_first(field).and_then(|v| v.as_str()).map(str::to_string);
            let (Some(collection), Some(id), Some(revision)) =
                (text_of(f.collection), text_of(f.id), doc.get_first(f.revision).and_then(|v| v.as_u64()))
            else {
                return Err(Error::corrupt("keyword index entry is missing its identifying fields"));
            };
            out.push(Candidate { collection, id, revision, score, chunk: None });
        }
        out.sort_by(|a, b| {
            b.score.total_cmp(&a.score).then_with(|| (&a.collection, &a.id).cmp(&(&b.collection, &b.id)))
        });
        Ok(out)
    }
}

/// [`crate::analyze`] as a Tantivy tokenizer, so Tantivy cuts words exactly as the
/// built-in index and the query side do (Thai included).
#[derive(Clone)]
struct DriplyTokenizer;

struct DriplyTokens {
    tokens: std::vec::IntoIter<crate::text::Token>,
    current: tantivy::tokenizer::Token,
    position: usize,
}

impl tantivy::tokenizer::Tokenizer for DriplyTokenizer {
    type TokenStream<'a> = DriplyTokens;
    fn token_stream<'a>(&'a mut self, text: &'a str) -> DriplyTokens {
        DriplyTokens {
            tokens: crate::text::analyze(text).into_iter(),
            current: tantivy::tokenizer::Token::default(),
            position: 0,
        }
    }
}

impl tantivy::tokenizer::TokenStream for DriplyTokens {
    fn advance(&mut self) -> bool {
        let Some(t) = self.tokens.next() else { return false };
        self.current = tantivy::tokenizer::Token {
            offset_from: t.start,
            offset_to: t.end,
            position: self.position,
            text: t.text,
            position_length: 1,
        };
        self.position += 1;
        true
    }
    fn token(&self) -> &tantivy::tokenizer::Token {
        &self.current
    }
    fn token_mut(&mut self) -> &mut tantivy::tokenizer::Token {
        &mut self.current
    }
}
