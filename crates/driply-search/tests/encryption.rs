//! What the search index leaves on disk when the database is encrypted (ADR 0008,
//! threat model T40).

mod common;
use common::*;
use driply_core::Db;
use driply_search::{Access, Document, KeywordEngine, Protection, SearchIndex, META_COLLECTION};

const WORD: &str = "zanzibarquokka";
const ID: &str = "idsecretmarmot";
const PRINCIPAL: &str = "principalsecretlemur";

fn secret_doc() -> Document {
    doc(ID, &format!("{WORD} appears in the middle of an otherwise dull sentence"), &[PRINCIPAL])
}

fn fill(db: &Db) -> Document {
    for i in 0..20 {
        put(db, &doc(&format!("d{i}"), &unique_text(&format!("d{i}"), 1), &["*"]));
    }
    let d = secret_doc();
    put(db, &d);
    d
}

/// The planted strings, and the raw bytes of the secret document's embedding.
fn secrets(d: &Document) -> Vec<(&'static str, Vec<u8>)> {
    let vector: Vec<u8> = d.chunks[0].vector.iter().flat_map(|x| x.to_le_bytes()).collect();
    vec![
        ("word", WORD.as_bytes().to_vec()),
        ("document id", ID.as_bytes().to_vec()),
        ("principal", PRINCIPAL.as_bytes().to_vec()),
        ("vector", vector[..32].to_vec()),
    ]
}

#[test]
fn an_encrypted_database_leaves_no_readable_text_ids_acls_or_vectors_in_the_index_files() {
    for (keyword, vector) in engines() {
        let label = format!("{keyword:?}/{vector:?}");
        // Control: a plaintext database's index DOES contain them, so the search below
        // would notice a leak.
        let plain = Temp::new("enc-control");
        let db = plain.db();
        let d = fill(&db);
        let index = SearchIndex::open(&db, config(keyword, vector, Some(plain.index_dir()))).unwrap();
        index.sync(&db).unwrap();
        index.flush(&db).unwrap();
        assert_eq!(index.status(&db).unwrap().storage, "plain", "{label}");
        drop(index);
        let snapshot = std::fs::read(plain.index_dir().join("vector.snap")).unwrap();
        for (what, needle) in secrets(&d) {
            // The vector snapshot holds ids, ACLs and vectors, not the text. USearch
            // keeps vectors in its own layout; the exact engine stores them scaled to
            // length 1, which these already are.
            if what == "word" || (what == "vector" && vector != driply_search::VectorEngine::Exact) {
                continue;
            }
            assert!(contains(&snapshot, &needle), "{label}: control: plaintext vector snapshot should show the {what}");
        }
        if keyword == KeywordEngine::Tantivy {
            // Tantivy encodes its word list so that a word is not a run of bytes in the
            // file, but the stored document id is, and marks these files as readable.
            let files = all_bytes(&plain.index_dir().join("keyword"));
            assert!(contains(&files, ID.as_bytes()), "{label}: control: plaintext Tantivy files should show the id");
        }

        let temp = Temp::new("enc-sealed");
        let db = temp.encrypted_db();
        let d = fill(&db);
        let index = SearchIndex::open(&db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
        index.sync(&db).unwrap();
        index.flush(&db).unwrap();
        assert_eq!(index.status(&db).unwrap().storage, "sealed", "{label}");
        assert_eq!(keyword_ids(&index, &db, WORD, &Access::principals([PRINCIPAL])), [ID], "{label}");
        drop(index);
        let bytes = all_bytes(&temp.index_dir());
        assert!(bytes.len() > 1000, "{label}: the sealed index is on disk");
        for (what, needle) in secrets(&d) {
            assert!(!contains(&bytes, &needle), "{label}: the {what} is readable in the sealed index files");
        }
        // No stray files: only the sealed snapshots.
        let mut names: Vec<String> = std::fs::read_dir(temp.index_dir())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        let expected: &[&str] =
            if keyword == KeywordEngine::Tantivy { &["keyword.sealed", "vector.snap"] } else { &["vector.snap"] };
        assert_eq!(names, expected, "{label}");

        // It opens again without being refilled (the built-in keyword index, which
        // keeps nothing, is the exception).
        let index = SearchIndex::open(&db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
        let report = index.sync(&db).unwrap();
        assert_eq!(report.events, 0, "{label}");
        assert_eq!(report.rebuilt_parts, u32::from(keyword == KeywordEngine::Basic), "{label}");
        assert_index_matches_db(&index, &db, &label);
    }
}

#[test]
fn the_index_key_is_itself_encrypted_inside_the_database() {
    let temp = Temp::new("enc-key");
    let db = temp.encrypted_db();
    fill(&db);
    let index = SearchIndex::open(&db, config(KeywordEngine::Basic, driply_search::VectorEngine::Exact, None)).unwrap();
    index.sync(&db).unwrap();
    let record = db.get(META_COLLECTION, "default").unwrap().expect("the index has a meta record");
    let driply_core::Value::Bytes(key) = record.value.get("key").unwrap().clone() else { panic!("key is bytes") };
    assert_eq!(key.len(), 32);
    drop(index);
    drop(db);
    let file = std::fs::read(temp.db_path()).unwrap();
    assert!(!contains(&file, &key), "the index key must not be readable in the database file");
    assert!(!contains(&file, WORD.as_bytes()));
}

#[test]
fn memory_only_writes_nothing_and_readable_leftovers_are_removed_when_sealed() {
    // Every protection setting, so that adding one (for example a readable index for
    // an encrypted database, removed by owner decision on 16 December 2026) fails to
    // compile here and gets a test of its own.
    for p in [Protection::Auto, Protection::MemoryOnly] {
        match p {
            Protection::Auto | Protection::MemoryOnly => {}
        }
    }
    let temp = Temp::new("enc-modes");
    let (keyword, vector) = *engines().last().unwrap();

    // Readable index files in the directory, left by an index of a plaintext database
    // (no setting writes readable files for an encrypted one).
    {
        let plain_db = open_db(&temp.0.join("plain.drip"), false);
        let pd = fill(&plain_db);
        let index = SearchIndex::open(&plain_db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
        index.sync(&plain_db).unwrap();
        index.flush(&plain_db).unwrap();
        assert_eq!(index.status(&plain_db).unwrap().storage, "plain");
        drop(index);
        let bytes = all_bytes(&temp.index_dir());
        assert!(contains(&bytes, PRINCIPAL.as_bytes()) && contains(&bytes, pd.id.as_bytes()));
    }

    let db = temp.encrypted_db();
    let d = fill(&db);
    let memory_dir = temp.0.join("memory-only");
    let mut memory = config(keyword, vector, Some(memory_dir.clone()));
    memory.protection = Protection::MemoryOnly;
    let index = SearchIndex::open(&db, memory).unwrap();
    index.sync(&db).unwrap();
    index.flush(&db).unwrap();
    assert_eq!(index.status(&db).unwrap().storage, "memory");
    assert!(!memory_dir.exists(), "memory-only must not even create the directory");
    assert_eq!(keyword_ids(&index, &db, WORD, &Access::all()), [ID]);
    drop(index);

    // The encrypted database's index, opened on the directory with readable leftovers,
    // deletes the readable data and keeps only sealed snapshots.
    let index = SearchIndex::open(&db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
    index.sync(&db).unwrap();
    index.flush(&db).unwrap();
    assert_eq!(index.status(&db).unwrap().storage, "sealed");
    assert_index_matches_db(&index, &db, "sealed over leftovers");
    drop(index);
    let bytes = all_bytes(&temp.index_dir());
    for (what, needle) in secrets(&d) {
        assert!(!contains(&bytes, &needle), "the {what} was left behind in readable index files");
    }
}

#[test]
fn tampered_swapped_or_foreign_sealed_files_are_discarded_and_the_index_refilled() {
    for (keyword, vector) in engines() {
        let label = format!("{keyword:?}/{vector:?}");
        let temp = Temp::new("enc-tamper");
        let db = temp.encrypted_db();
        fill(&db);
        let save = |db: &Db| {
            let index = SearchIndex::open(db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
            index.sync(db).unwrap();
            index.flush(db).unwrap();
        };
        save(&db);
        let files: Vec<_> = std::fs::read_dir(temp.index_dir()).unwrap().map(|e| e.unwrap().path()).collect();
        let originals: Vec<Vec<u8>> = files.iter().map(|f| std::fs::read(f).unwrap()).collect();
        type Damage = Box<dyn Fn(&[u8]) -> Vec<u8>>;
        let damages: Vec<(&str, Damage)> = vec![
            (
                "one bit flipped",
                Box::new(|b| {
                    let mut b = b.to_vec();
                    let at = b.len() / 2;
                    b[at] ^= 1;
                    b
                }),
            ),
            ("cut in half", Box::new(|b| b[..b.len() / 2].to_vec())),
            ("emptied", Box::new(|_| Vec::new())),
            ("replaced by noise", Box::new(|b| (0..b.len()).map(|i| (i * 31 % 251) as u8).collect())),
            // A readable snapshot header in place of a sealed one must not be trusted.
            (
                "plain header forged",
                Box::new(|b| {
                    let mut b = b.to_vec();
                    b[8] = 0;
                    b
                }),
            ),
        ];
        for (what, damage) in &damages {
            for (file, original) in files.iter().zip(&originals) {
                std::fs::write(file, damage(original)).unwrap();
            }
            let index = SearchIndex::open(&db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
            assert_index_matches_db(&index, &db, &format!("{label}: {what}"));
            index.flush(&db).unwrap();
        }
        // The two sealed files exchanged: each is authentic, but for the other purpose.
        if files.len() == 2 {
            save(&db);
            let (a, b) = (std::fs::read(&files[0]).unwrap(), std::fs::read(&files[1]).unwrap());
            std::fs::write(&files[0], b).unwrap();
            std::fs::write(&files[1], a).unwrap();
            let index = SearchIndex::open(&db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
            assert_index_matches_db(&index, &db, &format!("{label}: files exchanged"));
        }

        // Another encrypted database (so another index key) pointed at these files.
        save(&db);
        let other = Temp::new("enc-foreign");
        let other_db = other.encrypted_db();
        put(&other_db, &doc("mine", "entirely different contents", &["*"]));
        let index = SearchIndex::open(&other_db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
        assert!(keyword_ids(&index, &other_db, WORD, &Access::all()).is_empty(), "{label}");
        assert_index_matches_db(&index, &other_db, &format!("{label}: foreign database"));
    }
}
