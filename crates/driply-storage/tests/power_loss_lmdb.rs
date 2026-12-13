//! Power loss for the LMDB backend (DRIP-003, DRIP-008): a WEAKER check than redb's or
//! SQLite's, and this header says exactly how.
//!
//! LMDB's own file calls cannot be intercepted from here (it maps the file into memory and
//! calls the operating system directly), so the order and timing of its writes and syncs is
//! NOT observed. What can be tested is the other half of its commit protocol: LMDB never
//! overwrites a page the last committed state uses; a commit writes new pages into free
//! space, syncs, and only then overwrites one of two meta pages (0 and 1) to publish them.
//! If that ordering holds, then after a power failure the file is one of:
//!   * the old file plus ANY subset of the new commit's data pages, with the old meta page:
//!     must open as the previous commit;
//!   * the old file plus all the new data pages and the new meta page: the new commit.
//!
//! The test takes a snapshot of the real file after every commit of a real workload,
//! builds exactly those files from every consecutive pair of snapshots (subsets are random;
//! some pages are torn at 512-byte sector boundaries), reopens each with LMDB, and checks
//! the contents. A NEGATIVE CONTROL builds the file the ordering exists to prevent (new meta
//! page, only some of the data) and requires that it is detected as damaged, which shows the
//! check can fail.
//!
//! Not covered: whether LMDB (and the FlushFileBuffers call Driply adds on Windows) really
//! syncs data before the meta page; a torn meta page (LMDB assumes a single-sector write is
//! atomic, which is the same assumption the redb and SQLite models make); `Durability::NoSync`,
//! where no ordering is promised at all; a disk that lies about sync. Treat this as a check
//! of LMDB's recovery given its ordering, not of the ordering.

#![cfg(feature = "lmdb")]

use driply_storage::{Backend, BackendOptions, Durability, LmdbBackend};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const PAGE: usize = 4096;
const SECTOR: usize = 512;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

type State = BTreeMap<Vec<u8>, Vec<u8>>;
type Commit = Vec<(Vec<u8>, Option<Vec<u8>>)>;

fn workload() -> Vec<Commit> {
    let mut rng = Rng(0xD15C);
    let mut commits: Vec<Commit> = Vec::new();
    for i in 0..9u8 {
        let mut c: Commit = Vec::new();
        for j in 0..(1 + rng.below(4)) as u8 {
            let key = vec![1, i % 4, j];
            let len = [3usize, 100, 700, 5000, 30_000][rng.below(5)];
            c.push((key, Some((0..len).map(|n| (n as u8) ^ i).collect())));
        }
        if i % 3 == 2 {
            c.push((vec![1, 0, 0], None));
        }
        commits.push(c);
    }
    commits
}

fn states(commits: &[Commit]) -> Vec<State> {
    let mut all = vec![State::new()];
    let mut now = State::new();
    for c in commits {
        for (k, v) in c {
            match v {
                Some(v) => {
                    now.insert(k.clone(), v.clone());
                }
                None => {
                    now.remove(k);
                }
            }
        }
        all.push(now.clone());
    }
    all
}

fn options() -> BackendOptions {
    BackendOptions { durability: Durability::Durable, max_size_bytes: 32 * 1024 * 1024, ..BackendOptions::default() }
}

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Dir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let d = std::env::temp_dir().join(format!(
            "driply-pllmdb-{}-{tag}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }
    fn db(&self) -> PathBuf {
        self.0.join("test.drip")
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn read_all(backend: &dyn Backend) -> Result<State, String> {
    let r = backend.read().map_err(|e| e.to_string())?;
    Ok(r.scan(&[1], &[0xFF], 1_000_000, false).map_err(|e| e.to_string())?.into_iter().collect())
}

/// The file after the database was created (index 0) and after each commit.
fn snapshots() -> Vec<Vec<u8>> {
    let dir = Dir::new("record");
    let backend = LmdbBackend::open(dir.db(), options()).unwrap();
    let mut snaps = vec![std::fs::read(dir.db()).unwrap()];
    for commit in workload() {
        let mut w = backend.write().unwrap();
        for (k, v) in &commit {
            match v {
                Some(v) => w.put(k, v).unwrap(),
                None => {
                    w.delete(k).unwrap();
                }
            }
        }
        w.commit().unwrap();
        snaps.push(std::fs::read(dir.db()).unwrap());
    }
    snaps
}

fn page(img: &[u8], n: usize) -> Option<&[u8]> {
    img.get(n * PAGE..(n + 1) * PAGE)
}

/// Pages that differ between two snapshots, split into meta pages (0 and 1) and the rest.
fn changed(a: &[u8], b: &[u8]) -> (Vec<usize>, Vec<usize>) {
    let n = a.len().max(b.len()).div_ceil(PAGE);
    let (mut meta, mut data) = (Vec::new(), Vec::new());
    for p in 0..n {
        if page(a, p) != page(b, p) {
            if p < 2 {
                meta.push(p);
            } else {
                data.push(p);
            }
        }
    }
    (meta, data)
}

fn put_page(img: &mut Vec<u8>, from: &[u8], p: usize, rng: &mut Rng, torn: bool) {
    let Some(src) = page(from, p) else { return };
    if img.len() < (p + 1) * PAGE {
        img.resize((p + 1) * PAGE, 0);
    }
    if !torn {
        img[p * PAGE..(p + 1) * PAGE].copy_from_slice(src);
        return;
    }
    for s in 0..PAGE / SECTOR {
        if rng.below(2) == 0 {
            let (lo, hi) = (p * PAGE + s * SECTOR, p * PAGE + (s + 1) * SECTOR);
            img[lo..hi].copy_from_slice(&src[s * SECTOR..(s + 1) * SECTOR]);
        }
    }
}

/// Open an image with LMDB and return its contents, then prove it still takes a write.
fn open_image(dir: &Dir, img: &[u8]) -> Result<State, String> {
    let _ = std::fs::remove_file(dir.db());
    let _ = std::fs::remove_file(format!("{}-lock", dir.db().display()));
    std::fs::write(dir.db(), img).unwrap();
    let opened =
        std::panic::catch_unwind(|| LmdbBackend::open(dir.db(), BackendOptions { create: false, ..options() }));
    let backend = match opened {
        Ok(Ok(b)) => b,
        Ok(Err(e)) => return Err(format!("cannot open: {e}")),
        Err(_) => return Err("PANIC while opening".into()),
    };
    let state = read_all(&backend).map_err(|e| format!("cannot read: {e}"))?;
    let mut w = backend.write().map_err(|e| format!("not writable: {e}"))?;
    w.put(&[2, 0], b"after").map_err(|e| e.to_string())?;
    w.commit().map_err(|e| format!("commit after recovery: {e}"))?;
    Ok(state)
}

#[test]
fn lmdb_recovers_from_any_subset_of_a_commits_pages() {
    let snaps = snapshots();
    assert!(snaps.iter().all(|s| s.len() % PAGE == 0), "the file is not a whole number of 4 KiB pages");
    let allowed = states(&workload());
    assert_eq!(snaps.len(), allowed.len());
    let dir = Dir::new("replay");
    let mut rng = Rng(0x10AD);
    let (mut images, mut violations, mut with_data_pages) = (0usize, Vec::<String>::new(), 0usize);
    let (mut control_total, mut control_detected) = (0usize, 0usize);

    for i in 1..snaps.len() {
        let (a, b) = (&snaps[i - 1], &snaps[i]);
        let (meta, data) = changed(a, b);
        assert!(
            !meta.is_empty() && !data.is_empty(),
            "commit {i} changed no meta or data page: the diff is not seeing the commit"
        );
        with_data_pages += data.len();

        // The new commit fully on disk: must be the new state.
        images += 1;
        match open_image(&dir, b) {
            Ok(s) if s == allowed[i] => {}
            other => violations.push(format!("commit {i} complete: {:?}", other.map(|s| s.len()))),
        }

        // Old meta page(s), any subset of the new data pages (whole, torn, or missing): old state.
        let variants: Vec<Option<usize>> = std::iter::once(Some(0)) // none arrived
            .chain(std::iter::once(None)) // all arrived
            .chain((0..8).map(|v| Some(1 + v)))
            .collect();
        for v in variants {
            let mut img = a.clone();
            for &p in &data {
                let arrived = match v {
                    Some(0) => false,
                    None => true,
                    Some(_) => rng.below(3) != 0,
                };
                if arrived {
                    let torn = v.is_some() && v != Some(0) && rng.below(4) == 0;
                    put_page(&mut img, b, p, &mut rng, torn);
                }
            }
            // A longer file than the old one is also what a power loss after extending leaves.
            images += 1;
            match open_image(&dir, &img) {
                Ok(s) if s == allowed[i - 1] => {}
                other => {
                    violations.push(format!("commit {i}, old meta, data variant {v:?}: {:?}", other.map(|s| s.len())))
                }
            }
        }

        // Negative control: the new meta page with only part of the data behind it.
        let mut img = a.clone();
        for &p in &meta {
            put_page(&mut img, b, p, &mut rng, false);
        }
        for &p in data.iter().step_by(2) {
            put_page(&mut img, b, p, &mut rng, false);
        }
        control_total += 1;
        match open_image(&dir, &img) {
            Ok(s) if s == allowed[i] || s == allowed[i - 1] => {}
            _ => control_detected += 1,
        }
    }
    eprintln!(
        "lmdb: {} commits, {images} file images checked ({with_data_pages} changed data pages in total); negative control: {control_detected} of {control_total} broken files detected",
        snaps.len() - 1
    );
    assert!(
        violations.is_empty(),
        "{} violations, first: {:#?}",
        violations.len(),
        &violations[..violations.len().min(5)]
    );
    assert!(
        control_detected >= control_total / 2,
        "the negative control (new meta page without its data) was detected in only {control_detected} of {control_total} cases, so this test may not be able to see a broken commit"
    );
}
