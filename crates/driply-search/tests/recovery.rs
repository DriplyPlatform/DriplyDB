//! The index is derived data: whatever happens to it, the records are untouched and
//! the index comes back equal to the database. Covers unsaved work, lost and damaged
//! files, failures injected at every index operation, an older database behind a
//! newer index (also when written past it), a trimmed change feed, and a process
//! killed while indexing.

mod common;
use common::*;
use driply_core::{Db, FeedRead, FeedRetention};
use driply_search::{
    put_document, Access, Candidate, DocInput, ExactVectorIndex, Filter, IndexPart, KeywordEngine, KeywordIndex,
    PartStats, SearchConfig, SearchIndex, SearchRequest, Storage, VectorEngine, VectorIndex, Watermark,
};
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn fill(db: &Db, from: usize, to: usize, version: u64) {
    db.update(|tx| {
        for i in from..to {
            let id = format!("d{i}");
            put_document(tx, COLLECTION, &doc(&id, &unique_text(&id, version), &["*"]), 1)?;
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn work_that_was_not_saved_is_replayed_after_a_restart() {
    for (keyword, vector) in engines() {
        let label = format!("{keyword:?}/{vector:?}");
        let temp = Temp::new("unsaved");
        let db = temp.db();
        let mut cfg = config(keyword, vector, Some(temp.index_dir()));
        cfg.snapshot_min_interval = Duration::from_secs(3600);
        fill(&db, 0, 40, 1);
        let index = SearchIndex::open(&db, cfg.clone()).unwrap();
        index.sync(&db).unwrap();
        index.flush(&db).unwrap();
        fill(&db, 20, 60, 2);
        for i in 0..10 {
            remove(&db, &format!("d{i}"));
        }
        let saved = index.status(&db).unwrap().vector.unwrap().durable;
        index.sync(&db).unwrap();
        let status = index.status(&db).unwrap();
        assert_eq!(status.vector.unwrap().searchable.seq(), Some(status.head), "{label}");
        assert_eq!(status.vector.unwrap().durable, saved, "{label}: the vector snapshot is older");
        assert_eq!(saved.seq(), Some(status.head - 11), "{label}: one commit of 40 changes and 10 deletes since");
        // The feed keeps what the unsaved part needs: the index acknowledged only the saved position.
        let consumer = db.read().unwrap().feed_consumer("search:default").unwrap().unwrap();
        assert_eq!(Some(consumer.position.seq), saved.seq(), "{label}");
        drop(index); // no flush: as if the process had died here

        let index = SearchIndex::open(&db, cfg).unwrap();
        let before = index.status(&db).unwrap();
        assert_eq!(before.vector.unwrap().searchable, saved, "{label}");
        assert!(!before.lag.is_caught_up(), "{label}");
        let report = index.sync(&db).unwrap();
        assert_eq!(report.events, 50, "{label}: replayed from the older watermark");
        assert_index_matches_db(&index, &db, &label);
    }
}

fn damage_every_file(dir: &Path, how: &dyn Fn(&[u8]) -> Vec<u8>) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            damage_every_file(&path, how);
        } else {
            let bytes = std::fs::read(&path).unwrap();
            std::fs::write(&path, how(&bytes)).unwrap();
        }
    }
}

#[test]
fn a_lost_or_damaged_index_is_refilled_and_the_records_are_untouched() {
    for (keyword, vector) in engines() {
        let temp = Temp::new("damaged");
        let db = temp.db();
        fill(&db, 0, 60, 1);
        let records_before = all_documents(&db);
        let cfg = config(keyword, vector, Some(temp.index_dir()));
        type Damage = Box<dyn Fn(&Path)>;
        let damages: Vec<(&str, Damage)> = vec![
            ("directory deleted", Box::new(|dir| std::fs::remove_dir_all(dir).unwrap())),
            ("every file emptied", Box::new(|dir| damage_every_file(dir, &|_| Vec::new()))),
            ("every file cut in half", Box::new(|dir| damage_every_file(dir, &|b| b[..b.len() / 2].to_vec()))),
            (
                "every file cut by one byte",
                Box::new(|dir| damage_every_file(dir, &|b| b[..b.len().saturating_sub(1)].to_vec())),
            ),
            (
                "a bit flipped in every file",
                Box::new(|dir| {
                    damage_every_file(dir, &|b| {
                        let mut b = b.to_vec();
                        if !b.is_empty() {
                            let at = b.len() * 2 / 3;
                            b[at] ^= 0x04;
                        }
                        b
                    })
                }),
            ),
            (
                "every file replaced by noise",
                Box::new(|dir| damage_every_file(dir, &|b| (0..b.len()).map(|i| (i * 131 % 253) as u8).collect())),
            ),
        ];
        for (what, damage) in &damages {
            let label = format!("{keyword:?}/{vector:?}: {what}");
            let index = SearchIndex::open(&db, cfg.clone()).unwrap();
            index.sync(&db).unwrap();
            index.flush(&db).unwrap();
            drop(index);
            damage(&temp.index_dir());
            let index = SearchIndex::open(&db, cfg.clone()).unwrap();
            assert_index_matches_db(&index, &db, &label);
            // Searching the refilled index works and the records never changed.
            assert_eq!(keyword_ids(&index, &db, "uniqd7v1", &Access::all()), ["d7"], "{label}");
            assert_eq!(all_documents(&db), records_before, "{label}");
        }
    }
}

#[test]
fn an_index_ahead_of_a_restored_database_is_refilled() {
    // Restored and opened at once, or restored and written past the index's position
    // first: the feed position's token tells the two histories apart either way (the
    // outbox rounds could not see the second case).
    for written_after_restore in [false, true] {
        for (keyword, vector) in engines() {
            let label = format!("{keyword:?}/{vector:?} written after restore: {written_after_restore}");
            let temp = Temp::new("restored");
            let cfg = config(keyword, vector, Some(temp.index_dir()));
            let backup = temp.0.join("backup.drip");
            {
                let db = temp.db();
                fill(&db, 0, 20, 1);
                let index = SearchIndex::open(&db, cfg.clone()).unwrap();
                index.sync(&db).unwrap();
                db.backup(&backup).unwrap();
                fill(&db, 10, 40, 2); // after the backup
                index.sync(&db).unwrap();
                index.flush(&db).unwrap();
                assert_eq!(keyword_ids(&index, &db, "uniqd30v2", &Access::all()), ["d30"], "{label}");
            }
            // The operator restores the backup and keeps the newer index directory.
            let db = open_db(&backup, false);
            if written_after_restore {
                for i in 0..5 {
                    fill(&db, 50 + i, 51 + i, 3);
                }
            }
            let index = SearchIndex::open(&db, cfg).unwrap();
            let before = index.search(&db, &SearchRequest::keyword("uniqd30v2", 5), &Access::all()).unwrap();
            assert!(before.hits.is_empty(), "{label}: a document the restored database does not have");
            assert!(before.lag.rebuilding, "{label}: and the response says the index cannot be relied on yet");
            let report = index.sync(&db).unwrap();
            assert_eq!(report.rebuilt_parts, 2, "{label}");
            assert_index_matches_db(&index, &db, &label);
            assert_eq!(keyword_ids(&index, &db, "uniqd15v1", &Access::all()), ["d15"], "{label}");
            if written_after_restore {
                assert_eq!(keyword_ids(&index, &db, "uniqd52v3", &Access::all()), ["d52"], "{label}");
            }
        }
    }
}

/// A database whose feed keeps only the newest commit beyond what registered
/// consumers need.
fn tight_feed(db: &Db) {
    db.enable_change_feed(FeedRetention { keep_commits: 1, max_commits: None }).unwrap();
}

#[test]
fn a_changed_configuration_or_a_trimmed_feed_leads_to_a_refill() {
    for (keyword, vector) in engines() {
        let label = format!("{keyword:?}/{vector:?}");
        let temp = Temp::new("reconfigured");
        let db = temp.db();
        tight_feed(&db);
        fill(&db, 0, 30, 1);
        db.update(|tx| put_document(tx, "notes", &doc("n1", "uniqn1v1 a note in a second collection", &["*"]), 1))
            .unwrap();
        let cfg = config(keyword, vector, Some(temp.index_dir()));
        let index = SearchIndex::open(&db, cfg.clone()).unwrap();
        index.sync(&db).unwrap();
        index.flush(&db).unwrap();
        assert!(keyword_ids(&index, &db, "uniqn1v1", &Access::all()).is_empty(), "{label}: notes is not indexed");
        drop(index);

        // Now index both collections: the old data is for another configuration, so it
        // is refilled.
        let mut wider = cfg.clone();
        wider.collections.push("notes".to_string());
        let index = SearchIndex::open(&db, wider.clone()).unwrap();
        let report = index.sync(&db).unwrap();
        assert_eq!((report.rebuilt_parts, report.upserts), (2, 31), "{label}");
        assert_eq!(keyword_ids(&index, &db, "uniqn1v1", &Access::all()), ["n1"], "{label}");
        assert_eq!(keyword_ids(&index, &db, "uniqd3v1", &Access::all()), ["d3"], "{label}");
        index.flush(&db).unwrap();

        // The index stops holding the feed back; the feed is trimmed past it.
        assert!(index.release(&db).unwrap(), "{label}");
        drop(index);
        for i in 40..45 {
            fill(&db, i, i + 1, 1);
        }
        assert!(db.trim_change_feed().unwrap() > 0, "{label}");
        let index = SearchIndex::open(&db, wider).unwrap();
        assert!(index.status(&db).unwrap().lag.rebuilding, "{label}: its position is no longer in the feed");
        let report = index.sync(&db).unwrap();
        assert_eq!((report.rebuilt_parts, report.upserts), (2, 36), "{label}: 35 docs and 1 note");
        assert!(index.sync(&db).unwrap().lag.is_caught_up(), "{label}");
        assert_eq!(keyword_ids(&index, &db, "uniqn1v1", &Access::all()), ["n1"], "{label}");
        assert_eq!(keyword_ids(&index, &db, "uniqd42v1", &Access::all()), ["d42"], "{label}");
    }
}

#[test]
fn the_feed_keeps_commits_until_every_registered_index_has_saved_them() {
    let temp = Temp::new("two-indexes");
    let db = temp.db();
    tight_feed(&db);
    let named = |name: &str| {
        let mut c = config(KeywordEngine::Basic, VectorEngine::Exact, Some(temp.0.join(name)));
        c.name = name.to_string();
        c
    };
    let (fast, slow) = (SearchIndex::open(&db, named("fast")).unwrap(), SearchIndex::open(&db, named("slow")).unwrap());
    fill(&db, 0, 10, 1);
    fast.sync(&db).unwrap();
    slow.sync(&db).unwrap();
    let names: Vec<String> = db.feed_status().unwrap().unwrap().consumers.into_iter().map(|c| c.name).collect();
    assert_eq!(names, ["search:fast", "search:slow"]);

    for i in 10..25 {
        fill(&db, i, i + 1, 1);
    }
    fast.sync(&db).unwrap();
    db.trim_change_feed().unwrap();
    assert_eq!(keyword_ids(&slow, &db, "uniqd20v1", &Access::all()), Vec::<String>::new());
    let report = slow.sync(&db).unwrap();
    assert_eq!((report.events, report.rebuilt_parts), (15, 0), "the slow index replays; it does not start over");
    assert_index_matches_db(&fast, &db, "fast");
    assert_index_matches_db(&slow, &db, "slow");

    // An index that does not register is not waited for.
    let mut loose = named("loose");
    loose.feed_consumer = false;
    let loose = SearchIndex::open(&db, loose).unwrap();
    loose.sync(&db).unwrap();
    for i in 25..30 {
        fill(&db, i, i + 1, 1);
    }
    fast.sync(&db).unwrap();
    slow.sync(&db).unwrap();
    db.trim_change_feed().unwrap();
    let report = loose.sync(&db).unwrap();
    assert_eq!(report.rebuilt_parts, 2, "the loose index fell behind the trimmed feed");
    assert_index_matches_db(&loose, &db, "loose");
}

// ---------------------------------------------------------------------------
// Failures injected at every index operation
// ---------------------------------------------------------------------------

/// Passes everything through to a real index part until the shared countdown reaches
/// zero; from then on every changing operation fails, as a full disk or a dying
/// process would make it.
struct Faulty<P> {
    inner: P,
    remaining: Arc<AtomicI64>,
}

impl<P> Faulty<P> {
    fn step(&self) -> driply_search::Result<()> {
        if self.remaining.fetch_sub(1, Ordering::SeqCst) <= 0 {
            return Err(driply_search::Error::Io("injected failure".into()));
        }
        Ok(())
    }
}

impl<P: IndexPart> IndexPart for Faulty<P> {
    fn engine(&self) -> &'static str {
        self.inner.engine()
    }
    fn upsert(&self, doc: &DocInput<'_>) -> driply_search::Result<()> {
        self.step()?;
        self.inner.upsert(doc)
    }
    fn delete(&self, collection: &str, id: &str) -> driply_search::Result<()> {
        self.step()?;
        self.inner.delete(collection, id)
    }
    fn clear(&self) -> driply_search::Result<()> {
        self.step()?;
        self.inner.clear()
    }
    fn commit(&self, state: Watermark, persist: bool) -> driply_search::Result<()> {
        self.step()?;
        self.inner.commit(state, persist)
    }
    fn state(&self) -> Watermark {
        self.inner.state()
    }
    fn durable_state(&self) -> Watermark {
        self.inner.durable_state()
    }
    fn persist_is_cheap(&self) -> bool {
        self.inner.persist_is_cheap()
    }
    fn stats(&self) -> PartStats {
        self.inner.stats()
    }
}
impl<P: KeywordIndex> KeywordIndex for Faulty<P> {
    fn search(&self, text: &str, filter: &Filter<'_>, limit: usize) -> driply_search::Result<Vec<Candidate>> {
        self.inner.search(text, filter, limit)
    }
}
impl<P: VectorIndex> VectorIndex for Faulty<P> {
    fn dimensions(&self) -> usize {
        self.inner.dimensions()
    }
    fn search(&self, vector: &[f32], filter: &Filter<'_>, limit: usize) -> driply_search::Result<Vec<Candidate>> {
        self.inner.search(vector, filter, limit)
    }
}

fn open_faulty(db: &Db, cfg: &SearchConfig, remaining: &Arc<AtomicI64>) -> SearchIndex {
    SearchIndex::open_with(db, cfg.clone(), |storage: &Storage, identity: &str| {
        #[cfg(feature = "tantivy")]
        let keyword: Box<dyn KeywordIndex> = Box::new(Faulty {
            inner: driply_search::TantivyKeywordIndex::open(storage.clone(), identity, 50_000_000, true)?,
            remaining: remaining.clone(),
        });
        #[cfg(not(feature = "tantivy"))]
        let keyword: Box<dyn KeywordIndex> =
            Box::new(Faulty { inner: driply_search::BasicKeywordIndex::new(), remaining: remaining.clone() });
        let vector: Box<dyn VectorIndex> = Box::new(Faulty {
            inner: ExactVectorIndex::open(storage.clone(), identity, DIMS)?,
            remaining: remaining.clone(),
        });
        Ok((Some(keyword), Some(vector)))
    })
    .unwrap()
}

/// A workload with replay, deletes, a forced rebuild and saves; stopped by the first
/// injected failure.
fn workload(db: &Db, index: &SearchIndex) -> driply_search::Result<()> {
    index.sync(db)?;
    fill(db, 0, 12, 2);
    index.sync(db)?;
    for i in 0..4 {
        remove(db, &format!("d{i}"));
    }
    index.sync(db)?;
    index.flush(db)?;
    index.rebuild(db)?;
    fill(db, 12, 16, 3);
    index.sync(db)?;
    index.flush(db)
}

#[test]
fn a_failure_at_any_index_operation_leaves_an_index_that_recovers() {
    fail_at_every_operation(false);
}

#[test]
fn a_failure_at_any_operation_of_a_sealed_index_leaves_an_index_that_recovers() {
    fail_at_every_operation(true);
}

fn fail_at_every_operation(encrypted: bool) {
    {
        // First count the operations of a run without failures.
        let total = {
            let temp = Temp::new("faults-count");
            let db = open_db(&temp.db_path(), encrypted);
            fill(&db, 0, 8, 1);
            let cfg = config(KeywordEngine::Basic, VectorEngine::Exact, Some(temp.index_dir()));
            let remaining = Arc::new(AtomicI64::new(i64::MAX));
            let index = open_faulty(&db, &cfg, &remaining);
            workload(&db, &index).unwrap();
            i64::MAX - remaining.load(Ordering::SeqCst)
        };
        assert!(total > 60, "the workload should exercise many operations, got {total}");
        let mut failed_runs = 0;
        for fail_at in 0..total {
            let label = format!("encrypted={encrypted} failure at operation {fail_at} of {total}");
            let temp = Temp::new("faults");
            let db = open_db(&temp.db_path(), encrypted);
            fill(&db, 0, 8, 1);
            let cfg = config(KeywordEngine::Basic, VectorEngine::Exact, Some(temp.index_dir()));
            let remaining = Arc::new(AtomicI64::new(fail_at));
            let index = open_faulty(&db, &cfg, &remaining);
            if workload(&db, &index).is_err() {
                failed_runs += 1;
            }
            // Even the half-updated index in memory never discloses anything wrong.
            let r = index.search(&db, &SearchRequest::keyword("shared", 100), &Access::all()).unwrap();
            let live: Vec<String> = all_documents(&db).into_iter().map(|d| d.id).collect();
            assert!(r.hits.iter().all(|h| live.contains(&h.document.id)), "{label}");
            drop(index);
            // "Restart": whatever is on disk, a healthy index over it converges.
            remaining.store(i64::MAX, Ordering::SeqCst);
            let index = open_faulty(&db, &cfg, &remaining);
            assert_index_matches_db(&index, &db, &label);
        }
        assert_eq!(failed_runs, total, "every injected failure must surface as an error, not be swallowed");
    }
}

// ---------------------------------------------------------------------------
// A real process, killed while it indexes
// ---------------------------------------------------------------------------

const CHILD_DIR: &str = "DRIPLY_SEARCH_KILL_DIR";
const CHILD_MODE: &str = "DRIPLY_SEARCH_KILL_MODE";

fn kill_config(dir: &Path, mode: &str) -> (SearchConfig, bool) {
    // The most capable engines built in; "encrypted-exact" swaps the vector engine for
    // the exact one, whose results can be checked strictly.
    let (keyword, mut vector) = *engines().last().unwrap();
    if mode.ends_with("exact") {
        vector = VectorEngine::Exact;
    }
    let mut cfg = config(keyword, vector, Some(dir.join("index")));
    cfg.batch_size = 7; // many small commits, so a kill lands between and inside them
    (cfg, mode.starts_with("encrypted"))
}

/// Not a test of its own: the body of the process that gets killed. It writes and
/// indexes without end. Run by `a_process_killed_while_indexing_recovers`.
#[test]
fn kill_child() {
    let (Ok(dir), Ok(mode)) = (std::env::var(CHILD_DIR), std::env::var(CHILD_MODE)) else { return };
    let dir = std::path::PathBuf::from(dir);
    let (cfg, encrypted) = kill_config(&dir, &mode);
    let db = open_durable_db(&dir.join("data.drip"), encrypted);
    let index = SearchIndex::open(&db, cfg).unwrap();
    let mut n = db.read().unwrap().feed_head().unwrap().seq * 1000;
    let mut seed = 0x2545_F491_4F6C_DD1Du64 ^ n ^ u64::from(std::process::id());
    let mut next = |below: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % below
    };
    std::fs::write(dir.join("child-started"), b"").unwrap();
    loop {
        db.update(|tx| {
            for _ in 0..1 + next(12) {
                n += 1;
                let id = format!("d{}", next(80));
                if next(4) == 0 {
                    driply_search::delete_document(tx, COLLECTION, &id, 1)?;
                } else {
                    put_document(tx, COLLECTION, &doc(&id, &unique_text(&id, n), &["*"]), 1)?;
                }
            }
            Ok(())
        })
        .unwrap();
        if next(15) == 0 {
            index.rebuild(&db).unwrap();
        } else {
            index.sync(&db).unwrap();
        }
    }
}

#[test]
fn a_process_killed_while_indexing_recovers() {
    for mode in ["plain", "encrypted", "encrypted-exact"] {
        let temp = Temp::new("kill");
        let (cfg, encrypted) = kill_config(&temp.0, mode);
        let mut seen_documents = 0;
        let mut seen_behind = 0;
        for round in 0..8u64 {
            let started = temp.0.join("child-started");
            let _ = std::fs::remove_file(&started);
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["kill_child", "--exact", "--nocapture", "--test-threads=1"])
                .env(CHILD_DIR, &temp.0)
                .env(CHILD_MODE, mode)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while !started.exists() {
                assert!(std::time::Instant::now() < deadline, "the child never started");
                assert!(child.try_wait().unwrap().is_none(), "the child exited before it was killed");
                std::thread::sleep(Duration::from_millis(5));
            }
            // Let it work for a different time each round, then kill it without warning.
            std::thread::sleep(Duration::from_millis(150 + round * 167 % 700));
            assert!(child.try_wait().unwrap().is_none(), "{mode} round {round}: the child died by itself");
            child.kill().unwrap();
            child.wait().unwrap();

            let label = format!("{mode} round {round}");
            let db = open_durable_db(&temp.db_path(), encrypted);
            let index = SearchIndex::open(&db, cfg.clone()).unwrap();
            let status = index.status(&db).unwrap();
            if !status.lag.is_caught_up() {
                seen_behind += 1;
            }
            // Before catching up: nothing is returned that the database does not hold.
            let live: Vec<String> = all_documents(&db).into_iter().map(|d| d.id).collect();
            let r = index.search(&db, &SearchRequest::keyword("shared rivers", 200), &Access::all()).unwrap();
            assert!(r.hits.iter().all(|h| live.contains(&h.document.id)), "{label}");
            assert_index_matches_db(&index, &db, &label);
            index.flush(&db).unwrap();
            seen_documents += live.len();
        }
        assert!(seen_documents > 0, "{mode}: the child never wrote anything");
        // Not asserted as a hard rule (timing decides), but report it: how often the
        // kill left the index behind the database.
        println!("{mode}: index was behind the database after {seen_behind} of 8 kills");
    }
}
