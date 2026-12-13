//! Format migrations (ADR 0004, experimental) under simulated power loss, on redb.
//!
//! The disk model is the one in `crates/driply-storage/tests/power_loss.rs` (copied, since
//! integration tests of two crates cannot share a module): redb runs on a simulated disk
//! with a `view` (what reads see) and a `durable` copy (what certainly survives). A write
//! reaches `view` at once and `durable` only at the next `sync_data`. At a chosen step the
//! power fails, and the surviving file is `durable` plus ANY subset of the writes made
//! since the last sync, each kept whole, dropped, or torn at 512-byte sectors.
//!
//! The workload is a TEST-ONLY four-step plan (v1 -> v5) over a format-1 database that
//! holds ordinary user data plus a few hundred raw records the steps rewrite, move,
//! delete and grow. The framework runs each step as ONE write transaction (it has no
//! notion of a step spread over several commits), so a step here is one large commit that
//! spans many page writes. Every step also bumps a counter, so applying any step twice
//! changes the data: the steps are deliberately not idempotent.
//!
//! At every failure point of the migration run (not a sample), several surviving files
//! are rebuilt and each must:
//!   * open;
//!   * record a format version between 1 + (steps acknowledged before the power failed)
//!     and 1 + (steps whose commit had started);
//!   * hold exactly the contents an uninterrupted run has at that version (never a
//!     half-applied step, never a mixture of two versions);
//!   * migrate to the target when reopened with migration enabled, and then hold exactly
//!     what an uninterrupted run ends with.
//!
//! Scope: redb with an ideal disk only. SQLite and LMDB are not driven through this model
//! (their files cannot be intercepted this way), nor is a second power loss during the
//! re-run or a disk that lies about sync (except as the control below). The optional
//! pre-migration backup file, which `Db::open_migrating` writes through the real
//! filesystem, is covered on Windows by `migration_backup_power_loss.rs`.

use driply_core::{Db, Durability, Encryption, MigrationPlan, MigrationPolicy, MigrationStep, Options, Result, Value};
use driply_storage::{wrap_with_encryption, Backend, BackendKind, BackendOptions, KvRead, KvWrite, RedbBackend};
use redb::{BackendError, StorageBackend};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

// ---- simulated disk (same model as driply-storage/tests/power_loss.rs) ------------------

const SECTOR: usize = 512;

#[derive(Clone, Debug)]
enum Pending {
    Write(u64, Vec<u8>),
    SetLen(u64),
}

#[derive(Debug, Default)]
struct DiskState {
    view: Vec<u8>,
    durable: Vec<u8>,
    pending: Vec<Pending>,
    ops: usize,
    crash_at: Option<usize>,
    dead: bool,
    lies_about_sync: bool,
}

#[derive(Debug, Default)]
struct Disk(Mutex<DiskState>);

impl Disk {
    fn new(initial: Vec<u8>, crash_at: Option<usize>, lies: bool) -> Arc<Disk> {
        Arc::new(Disk(Mutex::new(DiskState {
            view: initial.clone(),
            durable: initial,
            crash_at,
            lies_about_sync: lies,
            ..DiskState::default()
        })))
    }
    fn dead(&self) -> bool {
        self.0.lock().unwrap().dead
    }
    fn ops(&self) -> usize {
        self.0.lock().unwrap().ops
    }
}

fn alive(s: &mut DiskState) -> bool {
    if s.dead {
        return false;
    }
    if s.crash_at == Some(s.ops) {
        s.dead = true;
        return false;
    }
    s.ops += 1;
    true
}

#[derive(Debug)]
struct PowerBackend(Arc<Disk>);

impl StorageBackend for PowerBackend {
    fn len(&self) -> std::result::Result<u64, BackendError> {
        Ok(self.0 .0.lock().unwrap().view.len() as u64)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::result::Result<(), BackendError> {
        let s = self.0 .0.lock().unwrap();
        let (start, end) = (offset as usize, offset as usize + out.len());
        if end > s.view.len() {
            return Err(BackendError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)));
        }
        out.copy_from_slice(&s.view[start..end]);
        Ok(())
    }
    fn set_len(&self, len: u64) -> std::result::Result<(), BackendError> {
        let mut s = self.0 .0.lock().unwrap();
        if alive(&mut s) {
            s.view.resize(len as usize, 0);
            s.pending.push(Pending::SetLen(len));
        }
        Ok(())
    }
    fn sync_data(&self) -> std::result::Result<(), BackendError> {
        let mut s = self.0 .0.lock().unwrap();
        if alive(&mut s) && !s.lies_about_sync {
            s.durable = s.view.clone();
            s.pending.clear();
        }
        Ok(())
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), BackendError> {
        let mut s = self.0 .0.lock().unwrap();
        if alive(&mut s) {
            let end = offset as usize + data.len();
            if end > s.view.len() {
                s.view.resize(end, 0);
            }
            s.view[offset as usize..end].copy_from_slice(data);
            s.pending.push(Pending::Write(offset, data.to_vec()));
        }
        Ok(())
    }
}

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

#[derive(Clone, Copy, Debug)]
enum Survivors {
    None,
    All,
    Random(u64),
}

fn surviving_file(s: &DiskState, survivors: Survivors) -> Vec<u8> {
    let mut img = s.durable.clone();
    let mut rng = Rng(match survivors {
        Survivors::Random(seed) => seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
        _ => 1,
    });
    for p in &s.pending {
        let fate = match survivors {
            Survivors::None => 0,
            Survivors::All => 1,
            Survivors::Random(_) => [0, 0, 1, 1, 1, 2][rng.below(6)], // dropped, whole, torn
        };
        match (p, fate) {
            (_, 0) => {}
            (Pending::SetLen(len), _) => img.resize(*len as usize, 0),
            (Pending::Write(off, data), 1) => apply_write(&mut img, *off as usize, data),
            (Pending::Write(off, data), _) => {
                let (start, end) = (*off as usize, *off as usize + data.len());
                let mut pos = start;
                while pos < end {
                    let upto = (((pos / SECTOR) + 1) * SECTOR).min(end);
                    if rng.below(2) == 0 {
                        apply_write(&mut img, pos, &data[pos - start..upto - start]);
                    }
                    pos = upto;
                }
            }
        }
    }
    img
}

fn apply_write(img: &mut Vec<u8>, at: usize, data: &[u8]) {
    if at + data.len() > img.len() {
        img.resize(at + data.len(), 0);
    }
    img[at..at + data.len()].copy_from_slice(data);
}

fn open_on(disk: Arc<Disk>, enc: Option<&Encryption>) -> std::result::Result<Box<dyn Backend>, String> {
    let db = redb::Database::builder().create_with_backend(PowerBackend(disk)).map_err(|e| e.to_string())?;
    let opts = BackendOptions { durability: Durability::Durable, ..BackendOptions::default() };
    let backend = RedbBackend::from_database(db, "simulated.drip".into(), opts).map_err(|e| e.to_string())?;
    wrap_with_encryption(Box::new(backend), enc).map_err(|e| e.to_string())
}

// ---- a backend wrapper that counts migration commits -----------------------------------

#[derive(Default)]
struct Counts {
    /// Commits that were called.
    started: AtomicUsize,
    /// Commits that returned success while the power was still on.
    acked: AtomicUsize,
}

struct Counting {
    inner: Box<dyn Backend>,
    disk: Arc<Disk>,
    counts: Arc<Counts>,
}
struct CountingWrite<'a> {
    inner: Box<dyn KvWrite + 'a>,
    disk: Arc<Disk>,
    counts: Arc<Counts>,
}
impl Backend for Counting {
    fn kind(&self) -> BackendKind {
        self.inner.kind()
    }
    fn id(&self) -> &'static str {
        self.inner.id()
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        self.inner.read()
    }
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        Ok(Box::new(CountingWrite { inner: self.inner.write()?, disk: self.disk.clone(), counts: self.counts.clone() }))
    }
    fn disk_bytes(&self) -> Result<u64> {
        self.inner.disk_bytes()
    }
    fn is_encrypted(&self) -> bool {
        self.inner.is_encrypted()
    }
}
impl KvRead for CountingWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn scan(&self, s: &[u8], e: &[u8], limit: usize, rev: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.inner.scan(s, e, limit, rev)
    }
}
impl KvWrite for CountingWrite<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.put(key, value)
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        self.inner.delete(key)
    }
    fn commit(self: Box<Self>) -> Result<()> {
        let this = *self;
        this.counts.started.fetch_add(1, Ordering::SeqCst);
        this.inner.commit()?;
        if !this.disk.dead() {
            this.counts.acked.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

// ---- the test-only plan v1 -> v5 ------------------------------------------------------

const REC: u8 = 0xF0; // records as written at v1
const IDX: u8 = 0xF1; // an index added by step 1
const MOVED: u8 = 0xF2; // records after step 2 moved them
const COUNTER: &[u8] = &[0xF3, b'n']; // bumped by every step: re-applying any step shows
const RECORDS: u16 = 64;

fn range(kv: &dyn KvRead, prefix: u8) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    kv.scan(&[prefix], &[prefix + 1], usize::MAX, false)
}
fn bump(kv: &mut dyn KvWrite) -> Result<()> {
    let n = kv.get(COUNTER)?.map_or(0, |b| u64::from_be_bytes(b.try_into().unwrap()));
    kv.put(COUNTER, &(n + 1).to_be_bytes())
}
/// v1 -> v2: append a byte to every record and add an index entry for it.
fn s1(kv: &mut dyn KvWrite) -> Result<()> {
    for (k, mut v) in range(kv, REC)? {
        v.push(0x02);
        kv.put(&k, &v)?;
        let mut ik = k.clone();
        ik[0] = IDX;
        kv.put(&ik, &(v.len() as u64).to_be_bytes())?;
    }
    bump(kv)
}
/// v2 -> v3: move every record to a new prefix, reversing its value.
fn s2(kv: &mut dyn KvWrite) -> Result<()> {
    for (k, mut v) in range(kv, REC)? {
        kv.delete(&k)?;
        let mut nk = k.clone();
        nk[0] = MOVED;
        v.reverse();
        kv.put(&nk, &v)?;
    }
    bump(kv)
}
/// v3 -> v4: drop every other record (and its index entry), rewrite the rest.
fn s3(kv: &mut dyn KvWrite) -> Result<()> {
    for (i, (k, v)) in range(kv, MOVED)?.into_iter().enumerate() {
        if i % 2 == 0 {
            kv.delete(&k)?;
            let mut ik = k.clone();
            ik[0] = IDX;
            kv.delete(&ik)?;
        } else {
            kv.put(&k, &v.iter().map(|b| b ^ 0x33).collect::<Vec<_>>())?;
        }
    }
    bump(kv)
}
/// v4 -> v5: grow every remaining record past a page.
fn s4(kv: &mut dyn KvWrite) -> Result<()> {
    for (k, v) in range(kv, MOVED)? {
        let mut nv = v.clone();
        nv.extend_from_slice(&v);
        nv.extend(std::iter::repeat_n(k[2], 2000));
        kv.put(&k, &nv)?;
    }
    bump(kv)
}

const STEPS: [fn(&mut dyn KvWrite) -> Result<()>; 4] = [s1, s2, s3, s4];

/// The plan with the first `n` steps (target `1 + n`).
fn plan(n: usize) -> MigrationPlan {
    let names = ["append+index", "move", "thin", "grow"];
    let steps = (0..n).map(|i| MigrationStep { from: 1 + i as u64, name: names[i], apply: STEPS[i] }).collect();
    MigrationPlan::new(1, steps).unwrap()
}

fn options() -> Options {
    Options { durability: Durability::Durable, ..Options::default() }
}

// ---- workload, references and checks ------------------------------------------------

type Dump = Vec<(Vec<u8>, Vec<u8>)>;

fn dump(backend: &dyn Backend) -> std::result::Result<Dump, String> {
    let r = backend.read().map_err(|e| e.to_string())?;
    r.scan(&[], &[0xFF, 0xFF], usize::MAX, false).map_err(|e| e.to_string())
}
fn version_of(d: &Dump) -> Option<u64> {
    let key = driply_core::meta_key("format_version");
    let v = &d.iter().find(|(k, _)| *k == key)?.1;
    Some(u64::from_be_bytes(v.as_slice().try_into().ok()?))
}
/// The logical contents of a file image, through a fresh simulated disk.
fn dump_image(image: Vec<u8>, enc: Option<&Encryption>) -> std::result::Result<Dump, String> {
    dump(&*open_on(Disk::new(image, None, false), enc)?)
}

/// A closed, durable format-1 database: raw records plus ordinary user data.
fn v1_image(enc: Option<&Encryption>) -> Vec<u8> {
    let disk = Disk::new(Vec::new(), None, false);
    let backend = open_on(disk.clone(), enc).unwrap();
    {
        let mut w = backend.write().unwrap();
        for i in 0..RECORDS {
            let [hi, lo] = i.to_be_bytes();
            let len = 200 + (i as usize * 37) % 900;
            w.put(&[REC, hi, lo], &(0..len).map(|n| (n as u8) ^ lo).collect::<Vec<_>>()).unwrap();
        }
        w.commit().unwrap();
    }
    let db = Db::with_backend(backend, &options()).unwrap();
    for i in 0..20 {
        db.put("people", &format!("p{i}"), &Value::map([("n", Value::Int(i))])).unwrap();
    }
    db.append("log", "e1", &Value::from("hello")).unwrap();
    drop(db);
    let s = disk.0.lock().unwrap();
    assert_eq!(s.durable, s.view, "the v1 file must be fully synced before the migration starts");
    s.durable.clone()
}

/// Run `plan` with migration enabled on a copy of `image`. Returns the disk afterwards.
fn migrate_image(
    image: Vec<u8>,
    plan: &MigrationPlan,
    enc: Option<&Encryption>,
    crash_at: Option<usize>,
    lies: bool,
    counts: &Arc<Counts>,
) -> (Arc<Disk>, std::result::Result<(), String>) {
    let disk = Disk::new(image, crash_at, lies);
    let outcome = open_on(disk.clone(), enc).and_then(|inner| {
        let backend = Counting { inner, disk: disk.clone(), counts: counts.clone() };
        Db::with_backend_migrating(Box::new(backend), &options(), plan, MigrationPolicy::Migrate)
            .map(drop) // closing is part of the run: power can fail during it too
            .map_err(|e| e.to_string())
    });
    (disk, outcome)
}

struct Fixture {
    enc: Option<Encryption>,
    v1: Vec<u8>,
    /// `reference[k]`: contents after an uninterrupted run of the first `k` steps.
    reference: Vec<Dump>,
}

fn fixture(enc: Option<Encryption>) -> Fixture {
    let v1 = v1_image(enc.as_ref());
    let reference: Vec<Dump> = (0..=STEPS.len())
        .map(|n| {
            let (disk, r) = migrate_image(v1.clone(), &plan(n), enc.as_ref(), None, false, &Arc::default());
            r.unwrap();
            let view = disk.0.lock().unwrap().view.clone();
            let d = dump_image(view, enc.as_ref()).unwrap();
            assert_eq!(version_of(&d), Some(1 + n as u64));
            d
        })
        .collect();
    for w in reference.windows(2) {
        assert_ne!(w[0], w[1], "every step must change the contents, or a lost step would go unseen");
    }
    Fixture { enc, v1, reference }
}

/// One surviving file. `Ok(version found)` or the violation.
fn check(f: &Fixture, image: Vec<u8>, acked: usize, started: usize) -> std::result::Result<u64, String> {
    let enc = f.enc.as_ref();
    let found = dump_image(image.clone(), enc).map_err(|e| format!("cannot reopen: {e}"))?;
    let v = version_of(&found).ok_or("no readable format_version")?;
    let (lowest, highest) = (1 + acked as u64, 1 + started.min(STEPS.len()) as u64);
    if v < lowest || v > highest {
        return Err(format!("format version {v} outside {lowest}..={highest} (acked {acked}, started {started})"));
    }
    if found != f.reference[(v - 1) as usize] {
        let k = f.reference.iter().position(|r| *r == found);
        return Err(format!("contents do not match version {v} (they match version {:?})", k.map(|k| k + 1)));
    }
    let (disk, rerun) = migrate_image(image, &plan(STEPS.len()), enc, None, false, &Arc::default());
    rerun.map_err(|e| format!("re-running the migration from version {v} failed: {e}"))?;
    let view = disk.0.lock().unwrap().view.clone();
    let after = dump_image(view, enc).map_err(|e| format!("cannot reopen after the re-run: {e}"))?;
    if after != *f.reference.last().unwrap() {
        return Err(format!("re-run from version {v} ended with different contents than an uninterrupted run"));
    }
    Ok(v)
}

struct Tally {
    violations: Vec<String>,
    points: usize,
    files: usize,
    /// Failure points where a step's commit had started but not been acknowledged.
    mid_step: usize,
    /// Surviving files found at each version 1..=5.
    by_version: [usize; 5],
}

fn explore(f: &Fixture, lies: bool, variants: u64) -> Tally {
    let full_plan = plan(STEPS.len());
    let (disk, r) = migrate_image(f.v1.clone(), &full_plan, f.enc.as_ref(), None, lies, &Arc::default());
    r.unwrap();
    let total = disk.ops();
    let mut t = Tally { violations: Vec::new(), points: 0, files: 0, mid_step: 0, by_version: [0; 5] };
    for crash_at in 0..=total {
        let counts = Arc::new(Counts::default());
        let (disk, _) = migrate_image(f.v1.clone(), &full_plan, f.enc.as_ref(), Some(crash_at), lies, &counts);
        let (acked, started) = (counts.acked.load(Ordering::SeqCst), counts.started.load(Ordering::SeqCst));
        t.points += 1;
        t.mid_step += usize::from(started > acked);
        let state = disk.0.lock().unwrap();
        let mut all = vec![Survivors::None, Survivors::All];
        all.extend((0..variants).map(|v| Survivors::Random(crash_at as u64 * 1000 + v)));
        for survivors in all {
            t.files += 1;
            let image = surviving_file(&state, survivors);
            let verdict = catch_unwind(AssertUnwindSafe(|| check(f, image, acked, started)))
                .unwrap_or_else(|_| Err("PANIC while reopening, reading or re-migrating".to_string()));
            match verdict {
                Ok(v) => t.by_version[(v - 1) as usize] += 1,
                Err(why) => {
                    t.violations.push(format!("power lost before operation {crash_at}, survivors {survivors:?}: {why}"))
                }
            }
        }
    }
    t
}

fn report(name: &str, t: &Tally) {
    eprintln!(
        "{name}: {} failure points, {} surviving files, {} points inside a step's commit, files per version 1..5: {:?}, {} violations",
        t.points,
        t.files,
        t.mid_step,
        t.by_version,
        t.violations.len()
    );
    assert!(
        t.violations.is_empty(),
        "{name}: {} violations, first: {:#?}",
        t.violations.len(),
        &t.violations[..t.violations.len().min(5)]
    );
    // Success guard: the failure points must actually land inside the steps, and the
    // surviving files must cover every version, or the checks above prove little.
    assert!(t.mid_step >= 4 * 10, "{name}: only {} failure points fell inside a step's commit", t.mid_step);
    assert!(t.by_version.iter().all(|&n| n > 0), "{name}: some version never survived: {:?}", t.by_version);
}

#[test]
fn migration_survives_power_loss_at_every_point() {
    let f = fixture(None);
    report("plaintext", &explore(&f, false, if cfg!(debug_assertions) { 2 } else { 6 }));
}

#[test]
fn migration_survives_power_loss_with_encryption() {
    let f = fixture(Some(Encryption::raw_key([9; 32])));
    report("encrypted", &explore(&f, false, if cfg!(debug_assertions) { 1 } else { 3 }));
}

/// The check must be able to fail: on a disk whose sync does nothing, acknowledged steps
/// are lost, and this test has to say so.
#[test]
fn the_test_notices_a_disk_that_lies_about_sync() {
    let f = fixture(None);
    let t = explore(&f, true, 1);
    eprintln!("lying disk: {} violations in {} files", t.violations.len(), t.files);
    assert!(!t.violations.is_empty(), "a disk that ignores sync went unnoticed: lost steps cannot be detected");
}
