//! Random operation sequences checked against a plain in-memory model (DRIP-008).
//!
//! The model is a few `BTreeMap`s and `Vec`s: too simple to share a bug with the
//! database. Every operation's result, and after every few operations the complete
//! contents, must match it, on every backend, with and without encryption, including
//! across reopening the file and after transactions that fail half way. Besides records
//! and streams it covers agent checkpoints and tasks: leases and their expiry, fencing
//! tokens, finishing with stale tokens, uncertain outcomes and reconciling them.
//!
//! Sequences come from a fixed list of seeds, so a failure names the seed and the step
//! and can be replayed exactly. This is random testing with a deterministic generator,
//! not coverage-guided fuzzing. It uses `NoSync` commits for speed: durability is
//! tested elsewhere (process-kill tests), not here.

use driply_core::{
    BackendKind, Db, Durability, Encryption, Error, Options, Read, StateRead, StreamRead, Task, TaskStatus, Value,
};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Small key spaces on purpose: operations must collide to be interesting.
const COLLECTIONS: [&str; 2] = ["alpha", "beta"];
const IDS: [&str; 10] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];
const STREAMS: [&str; 2] = ["log", "audit"];
const EVENT_IDS: [&str; 8] = ["e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8"];
const AGENTS: [&str; 3] = ["ag1", "ag2", "ag3"];
const TASKS: [&str; 8] = ["t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8"];
const WORKERS: [&str; 2] = ["w1", "w2"];

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

#[derive(Default)]
struct Model {
    records: BTreeMap<(String, String), (u64, Value)>,
    streams: HashMap<String, Vec<(String, Value)>>, // seq = index + 1
    checkpoints: BTreeMap<String, (u64, Value)>,
    tasks: BTreeMap<String, Task>,
    /// Fencing tokens issued so far in the workspace. Never reused, never rolled back
    /// unless the transaction that took one is discarded.
    fencing: u64,
}

type Outcome<T> = Result<T, &'static str>; // the error is the error code

impl Model {
    fn checkpoint(&mut self, agent: &str, expected: u64, payload: &Value) -> Outcome<u64> {
        let current = self.checkpoints.get(agent).map_or(0, |c| c.0);
        if current != expected {
            return Err("conflict");
        }
        self.checkpoints.insert(agent.to_string(), (current + 1, payload.clone()));
        Ok(current + 1)
    }

    fn task_create(&mut self, id: &str, payload: &Value) -> Outcome<Task> {
        if self.tasks.contains_key(id) {
            return Err("conflict");
        }
        let t = Task {
            id: id.to_string(),
            version: 1,
            status: TaskStatus::Pending,
            fencing_token: 0,
            owner: None,
            lease_expires_ms: 0,
            payload: payload.clone(),
            intent: Value::Null,
            outcome: Value::Null,
        };
        self.tasks.insert(id.to_string(), t.clone());
        Ok(t)
    }

    fn task_lease(&mut self, id: &str, worker: &str, ttl: u64, now: u64, intent: &Value) -> Outcome<Task> {
        let t = self.tasks.get_mut(id).ok_or("invalid_input")?;
        let allowed = match t.status {
            TaskStatus::Pending => true,
            TaskStatus::Leased => now >= t.lease_expires_ms,
            _ => false,
        };
        if !allowed {
            return Err("conflict");
        }
        self.fencing += 1;
        t.status = TaskStatus::Leased;
        t.fencing_token = self.fencing;
        t.owner = Some(worker.to_string());
        t.lease_expires_ms = now.saturating_add(ttl);
        t.intent = intent.clone();
        t.version += 1;
        Ok(t.clone())
    }

    fn task_finish(&mut self, id: &str, token: u64, status: TaskStatus, outcome: &Value) -> Outcome<Task> {
        if !matches!(status, TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Uncertain) {
            return Err("invalid_input");
        }
        let t = self.tasks.get_mut(id).ok_or("invalid_input")?;
        if t.status != TaskStatus::Leased || t.fencing_token != token {
            return Err("conflict");
        }
        t.status = status;
        t.outcome = outcome.clone();
        t.version += 1;
        Ok(t.clone())
    }

    fn task_reconcile(&mut self, id: &str, status: TaskStatus, outcome: &Value) -> Outcome<Task> {
        if !matches!(status, TaskStatus::Pending | TaskStatus::Completed | TaskStatus::Failed) {
            return Err("invalid_input");
        }
        let t = self.tasks.get_mut(id).ok_or("invalid_input")?;
        if t.status != TaskStatus::Uncertain {
            return Err("conflict");
        }
        t.status = status;
        t.outcome = outcome.clone();
        if status == TaskStatus::Pending {
            t.owner = None;
            t.lease_expires_ms = 0;
        }
        t.version += 1;
        Ok(t.clone())
    }
}

/// A task in the given state when there is one (most of the time), otherwise any task.
/// Uniform picking almost never lines up a finish with a task that is leased, or a
/// reconcile with one that is uncertain, so those operations would only be refused.
fn pick_task(rng: &mut Rng, m: &Model, status: TaskStatus) -> &'static str {
    let matching: Vec<&'static str> =
        TASKS.iter().copied().filter(|t| m.tasks.get(*t).is_some_and(|x| x.status == status)).collect();
    if !matching.is_empty() && rng.below(10) < 8 {
        matching[rng.below(matching.len())]
    } else {
        rng.pick(&TASKS)
    }
}

/// The database's answer, reduced to the same shape as the model's.
fn outcome<T>(r: Result<T, Error>) -> Outcome<T> {
    r.map_err(|e| e.code())
}

impl Model {
    fn put(&mut self, c: &str, id: &str, v: &Value) -> u64 {
        let key = (c.to_string(), id.to_string());
        let version = self.records.get(&key).map_or(0, |r| r.0) + 1;
        self.records.insert(key, (version, v.clone()));
        version
    }
    fn version(&self, c: &str, id: &str) -> u64 {
        self.records.get(&(c.to_string(), id.to_string())).map_or(0, |r| r.0)
    }
    fn scan(&self, c: &str, after: Option<&str>, limit: usize) -> Vec<(String, u64, Value)> {
        self.records
            .iter()
            .filter(|((col, id), _)| col == c && after.is_none_or(|a| id.as_str() > a))
            .take(limit)
            .map(|((_, id), (ver, v))| (id.clone(), *ver, v.clone()))
            .collect()
    }
    fn append(&mut self, s: &str, id: &str, v: &Value) -> (u64, bool) {
        let list = self.streams.entry(s.to_string()).or_default();
        if let Some(i) = list.iter().position(|(e, _)| e == id) {
            return (i as u64 + 1, true);
        }
        list.push((id.to_string(), v.clone()));
        (list.len() as u64, false)
    }
    fn events(&self, s: &str, after: u64, limit: usize) -> Vec<(u64, String, Value)> {
        self.streams.get(s).map_or(Vec::new(), |l| {
            l.iter()
                .enumerate()
                .map(|(i, (e, v))| (i as u64 + 1, e.clone(), v.clone()))
                .filter(|(seq, _, _)| *seq > after)
                .take(limit)
                .collect()
        })
    }
    fn head(&self, s: &str) -> u64 {
        self.streams.get(s).map_or(0, |l| l.len() as u64)
    }
}

struct Temp(PathBuf, BackendKind);
impl Temp {
    fn new(kind: BackendKind, tag: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-model-{}-{}-{tag}-{}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let t = Temp(p, kind);
        t.clean();
        t
    }
    fn clean(&self) {
        let _ = std::fs::remove_file(&self.0);
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        self.clean();
    }
}

fn value(rng: &mut Rng) -> Value {
    match rng.below(4) {
        0 => Value::Int(rng.next() as i64),
        1 => Value::from(format!("text-{}", rng.next() % 1000)),
        2 => Value::Bool(rng.below(2) == 0),
        _ => Value::Bytes((0..rng.below(40)).map(|_| rng.next() as u8).collect()),
    }
}

/// Everything the database holds must equal the model.
fn check_all(db: &Db, m: &Model, ctx: &str) {
    let r = db.read().unwrap();
    for c in COLLECTIONS {
        let got: Vec<_> = r.scan(c, None, 10_000).unwrap().into_iter().map(|x| (x.id, x.version, x.value)).collect();
        assert_eq!(got, m.scan(c, None, 10_000), "{ctx}: full scan of {c}");
    }
    for a in AGENTS {
        let got = r.checkpoint_get(a).unwrap().map(|c| (c.version, c.payload));
        assert_eq!(got, m.checkpoints.get(a).cloned(), "{ctx}: checkpoint of {a}");
    }
    for t in TASKS {
        assert_eq!(r.task(t).unwrap(), m.tasks.get(t).cloned(), "{ctx}: task {t}");
    }
    for s in STREAMS {
        assert_eq!(r.stream_head(s).unwrap(), m.head(s), "{ctx}: head of {s}");
        let got: Vec<_> = r.events(s, 0, 10_000).unwrap().into_iter().map(|e| (e.seq, e.event_id, e.payload)).collect();
        assert_eq!(got, m.events(s, 0, 10_000), "{ctx}: all events of {s}");
    }
}

fn run(kind: BackendKind, encrypted: bool, seed: u64, steps: usize) {
    let t = Temp::new(kind, &format!("s{seed}{}", if encrypted { "e" } else { "p" }));
    let options = Options {
        backend: kind,
        durability: fast(kind),
        max_size_bytes: 256 * 1024 * 1024,
        encryption: encrypted.then(|| Encryption::raw_key([5; 32])),
        ..Options::default()
    };
    let mut db = Db::open(&t.0, options.clone()).unwrap();
    let mut m = Model::default();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut tally = [0usize; 16];
    // Successful lease, finish, reconcile and reassignment of an expired lease: a run where
    // these never succeed would only be testing the refusals.
    let mut succeeded = [0usize; 4];
    let mut now: u64 = 1_000; // a virtual clock, so lease expiry is deterministic

    for step in 0..steps {
        let ctx = format!("{} encrypted={encrypted} seed={seed} step={step}", kind.as_str());
        let (c, id) = (rng.pick(&COLLECTIONS), rng.pick(&IDS));
        now += rng.below(300) as u64;
        let op = rng.below(160);
        match op {
            0..=24 => {
                tally[0] += 1;
                let v = value(&mut rng);
                assert_eq!(db.put(c, id, &v).unwrap(), m.put(c, id, &v), "{ctx}: put {c}/{id}");
            }
            25..=34 => {
                tally[1] += 1;
                // Half the time the right expected version, half the time a wrong one.
                let right = m.version(c, id);
                let expected = if rng.below(2) == 0 { right } else { right + 1 + rng.below(2) as u64 };
                let v = value(&mut rng);
                let got = db.update(|t| t.put_if(c, id, expected, &v));
                if expected == right {
                    assert_eq!(got.unwrap(), m.put(c, id, &v), "{ctx}: put_if {c}/{id}");
                } else {
                    assert_eq!(got.unwrap_err().code(), "conflict", "{ctx}: put_if with a wrong version");
                }
            }
            35..=44 => {
                tally[2] += 1;
                let existed = m.records.remove(&(c.to_string(), id.to_string())).is_some();
                assert_eq!(db.delete(c, id).unwrap(), existed, "{ctx}: delete {c}/{id}");
            }
            45..=54 => {
                tally[3] += 1;
                let got = db.get(c, id).unwrap().map(|r| (r.version, r.value));
                let want = m.records.get(&(c.to_string(), id.to_string())).cloned();
                assert_eq!(got, want, "{ctx}: get {c}/{id}");
            }
            55..=62 => {
                tally[4] += 1;
                let after = (rng.below(3) > 0).then(|| rng.pick(&IDS));
                let limit = 1 + rng.below(6);
                let got: Vec<_> = db
                    .read()
                    .unwrap()
                    .scan(c, after, limit)
                    .unwrap()
                    .into_iter()
                    .map(|x| (x.id, x.version, x.value))
                    .collect();
                assert_eq!(got, m.scan(c, after, limit), "{ctx}: scan {c} after {after:?} limit {limit}");
            }
            63..=74 => {
                tally[5] += 1;
                let (s, e) = (rng.pick(&STREAMS), rng.pick(&EVENT_IDS));
                let v = value(&mut rng);
                let got = db.append(s, e, &v).unwrap();
                let want = m.append(s, e, &v);
                assert_eq!((got.seq, got.duplicate), want, "{ctx}: append {s}/{e}");
            }
            75..=82 => {
                tally[6] += 1;
                let s = rng.pick(&STREAMS);
                let after = rng.below(6) as u64;
                let limit = 1 + rng.below(5);
                let got: Vec<_> = db
                    .read()
                    .unwrap()
                    .events(s, after, limit)
                    .unwrap()
                    .into_iter()
                    .map(|e| (e.seq, e.event_id, e.payload))
                    .collect();
                assert_eq!(got, m.events(s, after, limit), "{ctx}: events {s} after {after} limit {limit}");
                assert_eq!(db.read().unwrap().stream_head(s).unwrap(), m.head(s), "{ctx}: head {s}");
            }
            83..=91 => {
                tally[7] += 1;
                // A transaction that writes and then fails must leave nothing behind,
                // not even names it created.
                let before_catalog = db.info().unwrap().catalog_version;
                let fresh = format!("ghost{}", rng.below(5));
                let outcome: Result<(), Error> = db.update(|t| {
                    t.put(&fresh, "x", &Value::Int(1))?;
                    t.put(c, id, &Value::Int(-1))?;
                    t.append("ghost-stream", "g", &Value::Int(1))?;
                    Err(Error::invalid("deliberate failure"))
                });
                assert_eq!(outcome.unwrap_err().code(), "invalid_input", "{ctx}");
                assert_eq!(db.info().unwrap().catalog_version, before_catalog, "{ctx}: failed txn changed the catalog");
                assert!(db.get(&fresh, "x").unwrap().is_none(), "{ctx}: failed txn left a record");
            }
            92..=95 => {
                tally[8] += 1;
                // Close and reopen the file: everything must still be there.
                drop(db);
                db = Db::open(&t.0, Options { create: false, ..options.clone() }).unwrap();
                check_all(&db, &m, &format!("{ctx} after reopen"));
            }
            100..=111 => {
                tally[10] += 1;
                let a = rng.pick(&AGENTS);
                let right = m.checkpoints.get(a).map_or(0, |c| c.0);
                let expected = if rng.below(3) > 0 { right } else { right + 1 + rng.below(2) as u64 };
                let v = value(&mut rng);
                let want = m.checkpoint(a, expected, &v);
                assert_eq!(outcome(db.checkpoint(a, expected, &v)), want, "{ctx}: checkpoint {a} expecting {expected}");
            }
            112..=119 => {
                tally[11] += 1;
                let t = rng.pick(&TASKS);
                let v = value(&mut rng);
                let want = m.task_create(t, &v);
                assert_eq!(outcome(db.update(|x| x.task_create(t, &v))), want, "{ctx}: task_create {t}");
            }
            120..=133 => {
                tally[12] += 1;
                let (t, w) = (rng.pick(&TASKS), rng.pick(&WORKERS));
                let ttl = 50 + rng.below(400) as u64;
                let intent = value(&mut rng);
                let was_leased = m.tasks.get(t).is_some_and(|x| x.status == TaskStatus::Leased);
                let want = m.task_lease(t, w, ttl, now, &intent);
                if want.is_ok() {
                    succeeded[0] += 1;
                    succeeded[3] += usize::from(was_leased);
                }
                let got = outcome(db.update(|x| x.task_lease(t, w, ttl, now, &intent)));
                assert_eq!(got, want, "{ctx}: task_lease {t} to {w} at {now} for {ttl}");
            }
            134..=145 => {
                tally[13] += 1;
                let t = pick_task(&mut rng, &m, TaskStatus::Leased);
                let current = m.tasks.get(t).map_or(0, |x| x.fencing_token);
                // Mostly the right token; sometimes a stale or invented one.
                let token = match rng.below(5) {
                    0 => current.saturating_sub(1),
                    1 => current + 1 + rng.below(3) as u64,
                    _ => current,
                };
                // Uncertain is weighted up: it is the only way to reach reconcile, and a
                // finished task is final.
                let status = [
                    TaskStatus::Uncertain,
                    TaskStatus::Uncertain,
                    TaskStatus::Completed,
                    TaskStatus::Failed,
                    TaskStatus::Pending,
                ][rng.below(5)];
                let outcome_value = value(&mut rng);
                let want = m.task_finish(t, token, status, &outcome_value);
                succeeded[1] += usize::from(want.is_ok());
                let got = outcome(db.update(|x| x.task_finish(t, token, status, &outcome_value)));
                assert_eq!(got, want, "{ctx}: task_finish {t} token {token} as {status:?}");
            }
            146..=151 => {
                tally[14] += 1;
                let t = pick_task(&mut rng, &m, TaskStatus::Uncertain);
                let status =
                    [TaskStatus::Pending, TaskStatus::Completed, TaskStatus::Failed, TaskStatus::Leased][rng.below(4)];
                let outcome_value = value(&mut rng);
                let want = m.task_reconcile(t, status, &outcome_value);
                succeeded[2] += usize::from(want.is_ok());
                let got = outcome(db.update(|x| x.task_reconcile(t, status, &outcome_value)));
                assert_eq!(got, want, "{ctx}: task_reconcile {t} to {status:?}");
            }
            152..=155 => {
                tally[15] += 1;
                // A lease that is taken and then rolled back must not use up a fencing
                // token or change the task: the next real lease is checked against the
                // model's counter, which did not move.
                let (t, w) = (rng.pick(&TASKS), rng.pick(&WORKERS));
                let intent = value(&mut rng);
                let failed = db.update(|x| {
                    x.task_lease(t, w, 100, now, &intent)?;
                    Err::<(), _>(Error::invalid("deliberate failure"))
                });
                assert!(failed.is_err(), "{ctx}: the transaction was meant to fail");
                assert_eq!(
                    db.read().unwrap().task(t).unwrap(),
                    m.tasks.get(t).cloned(),
                    "{ctx}: rolled-back lease leaked"
                );
            }
            _ => {
                tally[9] += 1;
                check_all(&db, &m, &ctx);
            }
        }
    }
    check_all(&db, &m, &format!("{} encrypted={encrypted} seed={seed} final", kind.as_str()));
    // A run that never exercised an operation proves nothing about it.
    assert!(tally.iter().all(|&n| n > 0), "some operation never ran: {tally:?}");
    assert!(succeeded.iter().all(|&n| n > 0), "lease/finish/reconcile/reassign never succeeded: {succeeded:?}");
}

const SEEDS: [u64; 6] = [1, 2, 3, 0xC0FFEE, 0xDEAD_BEEF, 20_261_213];

#[test]
fn random_operations_match_the_model_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in SEEDS {
            run(kind, false, seed, 400);
        }
    }
}

#[test]
fn random_operations_match_the_model_with_encryption_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in SEEDS {
            run(kind, true, seed, 400);
        }
    }
}

// ---------------------------------------------------------------------------
// Storage quota (DRIP-008)
// ---------------------------------------------------------------------------
//
// The quota is accounted by hand: every tracked write and delete passes its own byte
// counts to `account`. A wrong count would drift silently, so this test never trusts
// the accounting. Its oracle is the raw key space itself: the logical size is the sum
// of key and value lengths of every record, event, event-ID, checkpoint and task key.
//
// Two databases run in lockstep. The *shadow* has no quota, and measures what each
// operation costs by running it inside a transaction it then rolls back. From that
// measurement the quota database's answer is predicted: refused exactly when some
// write adds bytes and would take the total past the quota. The quota database must
// agree, refusals must change nothing, and its logical size must equal the oracle.

use driply_core::WriteTxn;

const QUOTA: u64 = 1_200;

#[derive(Clone, Debug)]
enum Op {
    Put(&'static str, &'static str, Value),
    Delete(&'static str, &'static str),
    Append(&'static str, &'static str, Value),
    Checkpoint(&'static str, u64, Value),
    TaskCreate(&'static str, Value),
    Trim(&'static str, u64),
}

fn apply(t: &mut WriteTxn<'_>, op: &Op) -> Result<(), Error> {
    match op {
        Op::Put(c, id, v) => t.put(c, id, v).map(|_| ()),
        Op::Delete(c, id) => t.delete(c, id).map(|_| ()),
        Op::Append(s, e, v) => t.append(s, e, v).map(|_| ()),
        Op::Checkpoint(a, expected, v) => t.checkpoint(a, *expected, v).map(|_| ()),
        Op::TaskCreate(id, v) => t.task_create(id, v).map(|_| ()),
        Op::Trim(s, through) => t.trim(s, *through, true).map(|_| ()),
    }
}

/// Every tracked key with its stored value, read straight from the key space.
fn tracked<R: driply_core::Read + ?Sized>(r: &R) -> BTreeMap<Vec<u8>, Vec<u8>> {
    use driply_types::tag;
    let mut out = BTreeMap::new();
    let (mut start, end) = (vec![0u8], vec![0xFFu8]);
    loop {
        let page = r.kv().scan(&start, &end, 1000, false).unwrap();
        for (k, v) in &page {
            if matches!(k[0], tag::RECORD | tag::EVENT | tag::EVENT_ID | tag::CHECKPOINT | tag::TASK) {
                out.insert(k.clone(), v.clone());
            }
        }
        match page.last() {
            Some((k, _)) if page.len() == 1000 => {
                start = k.clone();
                start.push(0);
            }
            _ => break,
        }
    }
    out
}

fn size_of(pairs: &BTreeMap<Vec<u8>, Vec<u8>>) -> u64 {
    pairs.iter().map(|(k, v)| (k.len() + v.len()) as u64).sum()
}

fn random_op(rng: &mut Rng) -> Op {
    let (c, id) = (rng.pick(&COLLECTIONS), rng.pick(&IDS));
    match rng.below(10) {
        0..=3 => Op::Put(c, id, value(rng)),
        4..=5 => Op::Delete(c, id),
        6..=7 => Op::Append(rng.pick(&STREAMS), rng.pick(&EVENT_IDS), value(rng)),
        8 => match rng.below(3) {
            0 => Op::Checkpoint(rng.pick(&AGENTS), rng.below(3) as u64, value(rng)),
            1 => Op::TaskCreate(rng.pick(&TASKS), value(rng)),
            _ => Op::Trim(rng.pick(&STREAMS), rng.below(6) as u64),
        },
        _ => Op::Trim(rng.pick(&STREAMS), 1 + rng.below(5) as u64),
    }
}

fn run_quota(kind: BackendKind, encrypted: bool, seed: u64, steps: usize) {
    let tag = format!("q{seed}{}", if encrypted { "e" } else { "p" });
    let (tq, ts) = (Temp::new(kind, &format!("{tag}a")), Temp::new(kind, &format!("{tag}b")));
    let base = Options {
        backend: kind,
        durability: fast(kind),
        max_size_bytes: 256 * 1024 * 1024,
        encryption: encrypted.then(|| Encryption::raw_key([6; 32])),
        ..Options::default()
    };
    let with_quota = Options { quota_bytes: Some(QUOTA), ..base.clone() };
    let mut limited = Db::open(&tq.0, with_quota.clone()).unwrap();
    let shadow = Db::open(&ts.0, base).unwrap();
    let mut rng = Rng(seed.wrapping_mul(0xA24B_AED4_963E_E407) | 1);
    // refused, accepted, accepted while it GREW the total, accepted a shrink at the limit, failed for another reason
    let mut seen = [0usize; 5];

    for step in 0..steps {
        let ctx = format!("{} encrypted={encrypted} seed={seed} step={step}", kind.as_str());
        if rng.below(40) == 0 {
            drop(limited);
            limited = Db::open(&tq.0, Options { create: false, ..with_quota.clone() }).unwrap();
        }
        let ops: Vec<Op> = (0..1 + rng.below(3)).map(|_| random_op(&mut rng)).collect();

        // Measure on the shadow, then roll back: size after each operation, and the
        // first operation to fail for a reason other than quota.
        let mut sizes: Vec<u64> = Vec::new();
        let mut first_error: Option<(usize, &'static str)> = None;
        let before_shadow = tracked(&shadow.read().unwrap());
        let base_size = size_of(&before_shadow);
        let _ = shadow.update(|t| -> Result<(), Error> {
            for (i, op) in ops.iter().enumerate() {
                if let Err(e) = apply(t, op) {
                    first_error = Some((i, e.code()));
                    break;
                }
                sizes.push(size_of(&tracked(&*t)));
            }
            Err(Error::invalid("measurement only: roll back"))
        });
        assert_eq!(tracked(&shadow.read().unwrap()), before_shadow, "{ctx}: the measuring transaction leaked");

        let used = size_of(&tracked(&limited.read().unwrap()));
        assert_eq!(used, base_size, "{ctx}: the two databases drifted apart");
        assert_eq!(limited.info().unwrap().logical_bytes, used, "{ctx}: logical size differs from the real size");

        // Predict. Quota refusal comes at the first operation that adds bytes and ends
        // past the quota; an earlier operation's own failure comes first, in order.
        let mut predicted: Option<&'static str> = None;
        let mut previous = base_size;
        let mut grew = false;
        for (i, size) in sizes.iter().enumerate() {
            if *size > previous && *size > QUOTA {
                predicted = Some("quota_exhausted");
                break;
            }
            grew |= *size > previous;
            previous = *size;
            let _ = i;
        }
        if predicted.is_none() {
            predicted = first_error.map(|(_, code)| code);
        }

        let got = limited.update(|t| {
            for op in &ops {
                apply(t, op)?;
            }
            Ok(())
        });
        match (&got, predicted) {
            (Ok(()), None) => {
                seen[1] += 1;
                seen[2] += usize::from(grew);
                seen[3] += usize::from(!grew && base_size + 200 > QUOTA);
                shadow
                    .update(|t| {
                        for op in &ops {
                            apply(t, op)?;
                        }
                        Ok(())
                    })
                    .unwrap();
            }
            (Err(e), Some(code)) => {
                assert_eq!(e.code(), code, "{ctx}: wrong error for {ops:?}");
                if code == "quota_exhausted" {
                    seen[0] += 1;
                } else {
                    seen[4] += 1;
                }
            }
            (got, predicted) => panic!("{ctx}: database said {got:?}, prediction was {predicted:?}, for {ops:?}"),
        }

        let (after_limited, after_shadow) = (tracked(&limited.read().unwrap()), tracked(&shadow.read().unwrap()));
        assert_eq!(after_limited, after_shadow, "{ctx}: contents differ after {ops:?} (got {got:?})");
        let size = size_of(&after_limited);
        assert!(size <= QUOTA, "{ctx}: the quota database holds {size} bytes, over its quota of {QUOTA}");
        assert_eq!(limited.info().unwrap().logical_bytes, size, "{ctx}: logical size drifted from the real size");
    }
    assert!(seen[..3].iter().all(|&n| n > 0) && seen[4] > 0, "quota run did not exercise every case: {seen:?}");
}

#[test]
fn quota_accounting_matches_the_real_size_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in [1, 2, 3, 0xBEEF] {
            run_quota(kind, false, seed, 200);
        }
    }
}

#[test]
fn quota_accounting_is_identical_with_encryption_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in [1, 2] {
            run_quota(kind, true, seed, 200);
        }
    }
}

// ---------------------------------------------------------------------------
// Backup (DRIP-003, DRIP-008)
// ---------------------------------------------------------------------------
//
// `backup` promises one consistent point-in-time copy, taken while writers keep
// committing. Three things are checked, on every backend:
//   1. After random histories (records, events, checkpoints, tasks, trims, consumer
//      offsets) a backup holds exactly the key space of its source at that moment,
//      byte for byte, and stays that way while the source moves on. Conversion to
//      another key, or to and from plaintext, changes only the encryption.
//   2. While a writer commits transactions that each touch several keys, every backup
//      equals the state after exactly some number of whole transactions (never a torn
//      mix), and some backups were taken while the writer was running.
//   3. A backup refuses to overwrite, and the copy is independent of the original.

/// Every key and value from 0x00 up to (not including) 0xFF, as `backup` copies them.
type Dump = BTreeMap<Vec<u8>, Vec<u8>>;

fn dump(db: &Db) -> Dump {
    let r = db.read().unwrap();
    let mut out = BTreeMap::new();
    let (mut start, end) = (vec![0u8], vec![0xFFu8]);
    loop {
        let page = r.kv().scan(&start, &end, 1000, false).unwrap();
        out.extend(page.iter().cloned());
        match page.last() {
            Some((k, _)) if page.len() == 1000 => {
                start = k.clone();
                start.push(0);
            }
            _ => break,
        }
    }
    out
}

fn reopen(t: &Temp, options: &Options) -> Db {
    Db::open(&t.0, Options { create: false, ..options.clone() }).unwrap()
}

fn run_backup_history(kind: BackendKind, encrypted: bool, seed: u64, steps: usize) {
    let tag = format!("b{seed}{}", if encrypted { "e" } else { "p" });
    let src = Temp::new(kind, &format!("{tag}s"));
    let options = Options {
        backend: kind,
        durability: fast(kind),
        max_size_bytes: 256 * 1024 * 1024,
        encryption: encrypted.then(|| Encryption::raw_key([8; 32])),
        ..Options::default()
    };
    let db = Db::open(&src.0, options.clone()).unwrap();
    let mut rng = Rng(seed.wrapping_mul(0xD6E8_FEB8_6659_FD93) | 1);
    let mut taken: Vec<(Temp, Dump, Options)> = Vec::new();
    let mut consumers_used = false;

    for step in 0..steps {
        let ctx = format!("{} encrypted={encrypted} seed={seed} step={step}", kind.as_str());
        match rng.below(10) {
            0 => {
                let (s, c) = (rng.pick(&STREAMS), rng.pick(&["w1", "w2"]));
                let seq = rng.below(6) as u64;
                let _ = db.update(|t| {
                    if rng.below(4) == 0 {
                        t.reset_consumer(s, c, seq)
                    } else {
                        t.ack(s, c, seq).map(|_| ())
                    }
                });
                consumers_used = true;
            }
            1 => {
                let (s, e) = (rng.pick(&STREAMS), rng.below(6) as u64);
                let _ = db.update(|t| t.trim(s, e, false));
            }
            _ => {
                let ops: Vec<Op> = (0..1 + rng.below(3)).map(|_| random_op(&mut rng)).collect();
                let _ = db.update(|t| {
                    for op in &ops {
                        apply(t, op)?;
                    }
                    Ok(())
                });
            }
        }
        if step % 25 == 24 {
            let copy = Temp::new(kind, &format!("{tag}c{step}"));
            let expected = dump(&db);
            let copied = db.backup(&copy.0).unwrap();
            assert_eq!(copied as usize, expected.len(), "{ctx}: backup reported a different number of pairs");
            let opened = reopen(&copy, &options);
            assert_eq!(dump(&opened), expected, "{ctx}: backup differs from its source");
            assert_eq!(opened.info().unwrap().logical_bytes, db.info().unwrap().logical_bytes, "{ctx}: size differs");
            drop(opened);

            // Conversion changes only how the file is protected.
            let other = if encrypted { None } else { Some(Encryption::raw_key([9; 32])) };
            let conv = Temp::new(kind, &format!("{tag}v{step}"));
            db.backup_with(&conv.0, other.clone()).unwrap();
            let conv_options = Options { encryption: other, ..options.clone() };
            assert_eq!(dump(&reopen(&conv, &conv_options)), expected, "{ctx}: converted backup differs");
            if encrypted {
                // Opening the converted copy as if it were still encrypted must be refused or empty-handed.
                assert_eq!(
                    Db::open(&conv.0, Options { create: false, ..options.clone() }).err().map(|e| e.code()),
                    Some("invalid_input"),
                    "{ctx}: a key given for a plaintext copy must be refused"
                );
            }
            taken.push((copy, expected, options.clone()));
        }
    }
    assert!(consumers_used && taken.len() >= steps / 25 - 1, "backup history did not run as intended");

    // The copies were taken at different times and must not have moved since.
    for (i, (copy, expected, opts)) in taken.iter().enumerate() {
        assert_eq!(
            &dump(&reopen(copy, opts)),
            expected,
            "{} seed={seed}: backup {i} changed after it was taken",
            kind.as_str()
        );
    }
    // A copy is its own database: writing to it must not reach the source.
    if let Some((copy, _, opts)) = taken.last() {
        let before = dump(&db);
        let c = reopen(copy, opts);
        c.put("only_in_copy", "x", &Value::Int(1)).unwrap();
        drop(c);
        assert_eq!(dump(&db), before, "writing to a backup changed the source");
    }
    // Refuses to overwrite, and leaves the existing file alone.
    let (existing, _, _) = &taken[0];
    let before = std::fs::read(&existing.0).unwrap();
    assert_eq!(db.backup(&existing.0).unwrap_err().code(), "invalid_input");
    assert_eq!(std::fs::read(&existing.0).unwrap(), before, "a refused backup modified the target");
}

#[test]
fn backups_equal_their_source_after_random_histories() {
    for kind in BackendKind::available() {
        for encrypted in [false, true] {
            for seed in [1, 2, 3] {
                run_backup_history(kind, encrypted, seed, 150);
            }
        }
    }
}

/// What the database must hold after exactly `k` whole writer transactions.
fn expected_after(k: u64) -> (BTreeMap<String, i64>, u64) {
    let mut records = BTreeMap::new();
    for i in 1..=k {
        records.insert(format!("k{}", i % 5), i as i64);
    }
    if k > 0 {
        records.insert("ctr".to_string(), k as i64);
    }
    (records, k)
}

fn check_consistent(db: &Db, ctx: &str) -> u64 {
    let r = db.read().unwrap();
    let k = r.get("c", "ctr").unwrap().map_or(0, |rec| match rec.value {
        Value::Int(i) => i as u64,
        other => panic!("{ctx}: counter is {other:?}"),
    });
    let (want_records, want_events) = expected_after(k);
    let got: BTreeMap<String, i64> = r
        .scan("c", None, 100)
        .unwrap()
        .into_iter()
        .map(|rec| match rec.value {
            Value::Int(i) => (rec.id, i),
            other => panic!("{ctx}: unexpected {other:?}"),
        })
        .collect();
    assert_eq!(got, want_records, "{ctx}: records are not the state after {k} whole transactions (torn snapshot)");
    assert_eq!(r.stream_head("log").unwrap(), want_events, "{ctx}: event head disagrees with the counter {k}");
    let events = r.events("log", 0, 100_000).unwrap();
    assert_eq!(events.len() as u64, k, "{ctx}: wrong number of events for counter {k}");
    for (i, e) in events.iter().enumerate() {
        assert_eq!((e.seq, e.event_id.as_str()), (i as u64 + 1, format!("e{}", i + 1).as_str()), "{ctx}");
    }
    k
}

fn backups_taken_while_writing(kind: BackendKind, encrypted: bool) {
    use std::sync::atomic::AtomicBool;
    let src = Temp::new(kind, if encrypted { "wre" } else { "wrp" });
    let options = Options {
        backend: kind,
        durability: fast(kind),
        max_size_bytes: 256 * 1024 * 1024,
        encryption: encrypted.then(|| Encryption::raw_key([10; 32])),
        ..Options::default()
    };
    let db = Db::open(&src.0, options.clone()).unwrap();
    // Enough filler that a backup needs several pages, so the writer can commit between
    // them: a copy that did not use one snapshot throughout would then be torn.
    db.update(|t| {
        for i in 0..2500 {
            t.put("fill", &format!("f{i:05}"), &Value::Int(i))?;
        }
        Ok(())
    })
    .unwrap();
    let stop = AtomicBool::new(false);
    let written = AtomicUsize::new(0);
    let mut seen: Vec<u64> = Vec::new();

    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut i = 0u64;
            // Capped: every backup copies every event so far, so an unbounded writer would
            // make each backup slower than the last.
            while !stop.load(Ordering::Relaxed) && i < 2000 {
                i += 1;
                db.update(|t| {
                    t.put("c", &format!("k{}", i % 5), &Value::Int(i as i64))?;
                    t.append("log", &format!("e{i}"), &Value::Int(i as i64))?;
                    t.put("c", "ctr", &Value::Int(i as i64))?;
                    Ok(())
                })
                .unwrap();
                written.store(i as usize, Ordering::Relaxed);
            }
        });
        // Wait for the writer to get going, then take backups until several have
        // been captured with the writer still running.
        while written.load(Ordering::Relaxed) < 50 {
            std::thread::yield_now();
        }
        for n in 0..8 {
            let copy = Temp::new(kind, &format!("wr{encrypted}{n}"));
            db.backup(&copy.0).unwrap();
            let c = reopen(&copy, &options);
            let k = check_consistent(&c, &format!("{} encrypted={encrypted} backup {n}", kind.as_str()));
            seen.push(k);
        }
        stop.store(true, Ordering::Relaxed);
    });
    let finished = check_consistent(&db, "the source after the writer stopped");
    assert!(seen.windows(2).all(|w| w[0] <= w[1]), "later backups hold less than earlier ones: {seen:?}");
    assert!(
        seen.iter().any(|&k| k > 0 && k < finished),
        "no backup was taken while writes were in flight: {seen:?} of {finished}"
    );
}

#[test]
fn backups_taken_while_writers_commit_are_never_torn() {
    for kind in BackendKind::available() {
        backups_taken_while_writing(kind, false);
        backups_taken_while_writing(kind, true);
    }
}

/// `backup` copies a thousand pairs at a time. Sizes either side of every page boundary
/// must come out whole, including exactly one and two full pages.
#[test]
fn backups_are_whole_across_page_boundaries() {
    for kind in BackendKind::available() {
        for encrypted in [false, true] {
            let src = Temp::new(kind, if encrypted { "pgE" } else { "pgP" });
            let options = Options {
                backend: kind,
                durability: fast(kind),
                max_size_bytes: 256 * 1024 * 1024,
                encryption: encrypted.then(|| Encryption::raw_key([11; 32])),
                ..Options::default()
            };
            let db = Db::open(&src.0, options.clone()).unwrap();
            let mut made = 0;
            // Total pairs to aim for, each added one record at a time from the base size.
            for target in [999usize, 1000, 1001, 1999, 2000, 2001, 3500] {
                loop {
                    let have = dump(&db).len();
                    if have >= target {
                        assert_eq!(have, target, "{}: could not land on {target} pairs (had {have})", kind.as_str());
                        break;
                    }
                    db.update(|t| {
                        for _ in have..target.min(have + 200) {
                            made += 1;
                            t.put("pg", &format!("p{made:06}"), &Value::Int(made as i64))?;
                        }
                        Ok(())
                    })
                    .unwrap();
                }
                let copy = Temp::new(kind, &format!("pgc{target}{encrypted}"));
                let copied = db.backup(&copy.0).unwrap();
                assert_eq!(
                    copied as usize,
                    target,
                    "{} encrypted={encrypted}: pairs reported for {target}",
                    kind.as_str()
                );
                assert_eq!(
                    dump(&reopen(&copy, &options)),
                    dump(&db),
                    "{} encrypted={encrypted}: backup of {target} pairs",
                    kind.as_str()
                );
            }
        }
    }
}

/// Fast commits for tests. LMDB refuses `NoSync` (threat model T32), so it runs durable.
fn fast(kind: BackendKind) -> Durability {
    if kind.as_str() == "lmdb" {
        Durability::Durable
    } else {
        Durability::NoSync
    }
}
