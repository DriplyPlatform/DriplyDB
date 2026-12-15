//! End-to-end tests of the `driply` binary, including recovery after the
//! process is killed mid-workload (DRIP-003 / DRIP-008).
//!
//! The kill test covers abrupt process termination. It does not simulate power
//! loss: the operating system still flushes what the process handed it.

use driply_core::{Db, Encryption, Options, Read, StreamRead, Value};
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};

const BIN: &str = env!("CARGO_BIN_EXE_driply");

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Temp {
        let p = std::env::temp_dir().join(format!("driply-cli-{}-{name}.drip", std::process::id()));
        let _ = std::fs::remove_file(&p);
        Temp(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for suffix in ["-wal", "-shm", "-lock"] {
            let mut side = self.0.clone().into_os_string();
            side.push(suffix);
            let _ = std::fs::remove_file(side);
        }
    }
}

fn driply(db: &Temp, args: &[&str]) -> (i32, serde_json::Value, String) {
    let out = Command::new(BIN).arg(&db.0).args(args).output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let json = serde_json::from_str(&stdout).unwrap_or(serde_json::Value::String(stdout));
    (out.status.code().unwrap_or(-1), json, String::from_utf8_lossy(&out.stderr).into_owned())
}

fn ok(db: &Temp, args: &[&str]) -> serde_json::Value {
    let (code, json, stderr) = driply(db, args);
    assert_eq!(code, 0, "{args:?} failed: {stderr}");
    json
}

#[test]
fn command_line_round_trip() {
    let t = Temp::new("roundtrip");
    assert_eq!(ok(&t, &["put", "people", "p1", r#"{"name":"ann","age":30}"#])["version"], 1);
    assert_eq!(ok(&t, &["put", "people", "p2", r#"{"name":"bob","age":25}"#])["version"], 1);
    assert_eq!(ok(&t, &["put", "notes", "n1", "plain text, not json"])["version"], 1);
    assert_eq!(ok(&t, &["get", "people", "p1"])["value"]["age"], 30);
    assert_eq!(ok(&t, &["get", "notes", "n1"])["value"], "plain text, not json");
    assert!(ok(&t, &["get", "people", "nobody"]).is_null());

    let q = ok(&t, &["query", "from people | filter age > $min | sort age desc | select name", "min=20"]);
    assert_eq!(q["rows"][0]["name"], "ann");
    assert_eq!(q["rows"][1]["id"], "p2");
    assert_eq!(ok(&t, &["query", "from people | count"])["count"], 2);
    let (code, _, stderr) = driply(&t, &["query", "bad"]);
    assert_eq!(code, 1);
    assert!(stderr.starts_with("error: invalid_input:"), "{stderr}");
    assert!(ok(&t, &["explain", r#"from people | filter id == "p1""#]).as_str().unwrap().contains("point lookup"));

    assert_eq!(ok(&t, &["append", "log", "e1", "task completed"])["seq"], 1);
    assert_eq!(ok(&t, &["append", "log", "e1", "task completed"])["duplicate"], true);
    assert_eq!(ok(&t, &["append", "log", "e2", "{}"])["seq"], 2);
    assert_eq!(ok(&t, &["ack", "log", "worker", "1"])["offset"], 1);
    assert_eq!(ok(&t, &["pending", "log", "worker"])["events"][0]["event_id"], "e2");
    assert_eq!(driply(&t, &["trim", "log", "2"]).0, 1, "consumer has not read event 2");

    assert_eq!(ok(&t, &["checkpoint", "agent1", "0", "ready"])["version"], 1);
    let (code, _, stderr) = driply(&t, &["checkpoint", "agent1", "0", "again"]);
    assert_eq!(code, 1);
    assert!(stderr.starts_with("error: conflict:"), "{stderr}");
    assert_eq!(ok(&t, &["state", "agent1"])["payload"], "ready");

    ok(&t, &["task", "create", "t1", r#"{"do":"send"}"#]);
    let leased = ok(&t, &["task", "lease", "t1", "w1", "60000", "sending"]);
    let token = leased["fencing_token"].to_string();
    assert_eq!(driply(&t, &["task", "finish", "t1", "999", "completed"]).0, 1);
    assert_eq!(ok(&t, &["task", "finish", "t1", &token, "completed", "sent"])["status"], "completed");
    assert_eq!(ok(&t, &["task", "get", "t1"])["outcome"], "sent");

    ok(&t, &["remember", "m1", "team", "semantic", "Acme prefers email", "doc://crm/1"]);
    ok(&t, &["remember", "m2", "team", "episodic", "Lunch was good"]);
    let hits = ok(&t, &["recall", "team", "acme email"]);
    assert_eq!(hits["hits"].as_array().unwrap().len(), 1);
    assert_eq!(hits["hits"][0]["memory"]["source_refs"][0], "doc://crm/1");
    let ctx = ok(&t, &["context", "team", "acme", "100"]);
    assert_eq!(ctx["items"][0]["memory_id"], "m1");
    assert_eq!(ctx["tokens_are_estimates"], true);
    assert_eq!(ok(&t, &["forget", "m1"])["deleted"], true);
    assert_eq!(ok(&t, &["recall", "team", "acme"])["hits"].as_array().unwrap().len(), 0);

    let info = ok(&t, &["info"]);
    assert_eq!(info["backend"], "redb");
    assert_eq!(info["collections"], serde_json::json!(["_memory", "notes", "people"]));
    assert_eq!(driply(&t, &["nonsense"]).0, 2);
}

/// Kill the writer process repeatedly and check that every acknowledged commit is
/// still there. With `encrypted`, the database is encrypted at rest throughout.
fn kill_test(backend: &str, encrypted: bool) {
    let t = Temp::new(&format!("kill-{backend}{}", if encrypted { "-enc" } else { "" }));
    let key_file = Temp::new(&format!("kill-{backend}-key{}", if encrypted { "-enc" } else { "" }));
    let encryption = encrypted.then(|| Encryption::raw_key([9; 32]));
    if encrypted {
        std::fs::write(&key_file.0, "09".repeat(32)).unwrap();
    }
    let mut next = 0u64;
    let mut acked_total: Vec<String> = Vec::new();
    for round in 0..4u64 {
        let mut command = Command::new(BIN);
        command.args(["--backend", backend]);
        if encrypted {
            command.arg("--key-file").arg(&key_file.0);
        }
        let mut child = command
            .arg(&t.0)
            .args(["ack-writer", &next.to_string(), "1000000"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        // Let it acknowledge a varying number of commits, then kill it mid-flight.
        for _ in 0..(15 + round * 10) {
            acked_total.push(lines.next().expect("writer exited early").unwrap());
        }
        child.kill().unwrap();
        child.wait().unwrap();
        // Lines already in the pipe were acknowledged before the kill too.
        acked_total.extend(lines.map_while(|l| l.ok()).filter(|l| l.len() == 9));

        let db = Db::open(&t.0, Options { create: false, encryption: encryption.clone(), ..Default::default() })
            .expect("reopen after kill");
        let r = db.read().unwrap();
        let mut stored = Vec::new();
        loop {
            let page = r.scan("crash", stored.last().map(|s: &String| s.as_str()), 1000).unwrap();
            if page.is_empty() {
                break;
            }
            stored.extend(page.into_iter().map(|rec| rec.id));
        }
        // No acknowledged commit is lost.
        for id in &acked_total {
            assert!(stored.binary_search(id).is_ok(), "{backend} round {round}: acknowledged {id} is missing");
        }
        // Commits are all-or-nothing and in order: the survivors are a gap-free
        // prefix, with at most one commit that landed without being acknowledged.
        let expected: Vec<String> = (0..stored.len() as u64).map(|i| format!("w{i:08}")).collect();
        assert_eq!(stored, expected, "{backend} round {round}");
        // Each kill can leave one commit that landed before its acknowledgement
        // was printed, and those accumulate across rounds, so allow one per kill.
        assert!(stored.len() <= acked_total.len() + round as usize + 1, "{backend} round {round}");
        // The record and its event were written in one transaction.
        assert_eq!(r.stream_head("crash_log").unwrap(), stored.len() as u64);
        let last = r.get("crash", stored.last().unwrap()).unwrap().unwrap();
        assert_eq!(last.value, Value::Int(stored.len() as i64 - 1));
        next = stored.len() as u64;
    }
    assert!(acked_total.len() >= 120);
}

#[test]
fn acknowledged_commits_survive_process_kill_redb() {
    kill_test("redb", false);
}

#[test]
fn acknowledged_commits_survive_process_kill_sqlite() {
    kill_test("sqlite", false);
}

#[test]
fn acknowledged_commits_survive_process_kill_lmdb() {
    kill_test("lmdb", false);
}

#[test]
fn backend_flag_creates_and_detects() {
    for backend in ["redb", "sqlite", "lmdb"] {
        let t = Temp::new(&format!("flag-{backend}"));
        let out =
            Command::new(BIN).args(["--backend", backend]).arg(&t.0).args(["put", "c", "k", "1"]).output().unwrap();
        assert!(out.status.success(), "{backend}: {}", String::from_utf8_lossy(&out.stderr));
        // Reopening without the flag finds the same engine.
        assert_eq!(ok(&t, &["info"])["backend"], backend);
        assert_eq!(ok(&t, &["get", "c", "k"])["value"], 1);
    }
    let t = Temp::new("flag-bad");
    let out = Command::new(BIN).args(["--backend", "rocksdb"]).arg(&t.0).arg("info").output().unwrap();
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn acknowledged_commits_survive_process_kill_redb_encrypted() {
    kill_test("redb", true);
}

#[test]
fn acknowledged_commits_survive_process_kill_sqlite_encrypted() {
    kill_test("sqlite", true);
}

#[test]
fn acknowledged_commits_survive_process_kill_lmdb_encrypted() {
    kill_test("lmdb", true);
}

#[test]
fn cache_mib_is_validated_and_does_not_change_results() {
    let t = Temp::new("cachemib");
    let run = |args: &[&str]| {
        let out = Command::new(BIN).args(args).arg(&t.0).args(["put", "c", "a", "1"]).output().unwrap();
        (out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    assert_eq!(run(&["--cache-mib", "64"]).0, 0);
    assert_eq!(ok(&t, &["get", "c", "a"])["value"], 1);
    for bad in ["0", "abc", "-5", "999999"] {
        let (code, err) = run(&["--cache-mib", bad]);
        assert_eq!(code, 2, "{bad}: {err}");
        assert!(err.contains("--cache-mib needs"), "{err}");
    }
}

/// `--verify` opens a healthy file on every engine, and refuses a damaged redb file
/// with an error exit instead of crashing (docs/threat-model.md T28).
#[test]
fn verify_flag_accepts_healthy_files_and_refuses_damaged_ones() {
    for backend in ["redb", "sqlite", "lmdb"] {
        let t = Temp::new(&format!("verify-{backend}"));
        let run = |extra: &[&str], cmd: &[&str]| {
            let out = Command::new(BIN).args(["--backend", backend]).args(extra).arg(&t.0).args(cmd).output().unwrap();
            (out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stderr).into_owned())
        };
        for i in 0..200 {
            assert_eq!(run(&[], &["put", "c", &format!("id{i}"), &format!("\"{}\"", "x".repeat(300))]).0, 0);
        }
        assert_eq!(run(&["--verify"], &["get", "c", "id7"]).0, 0, "{backend}: a healthy file must open verified");
        if backend == "redb" {
            let mut bytes = std::fs::read(&t.0).unwrap();
            let mut refused = 0;
            for n in 1..20usize {
                let original = bytes.clone();
                let at = bytes.len() * n / 20;
                bytes[at] ^= 0x40;
                std::fs::write(&t.0, &bytes).unwrap();
                let (code, err) = run(&["--verify"], &["get", "c", "id7"]);
                assert!(code == 0 || code == 1, "damage at {at}: exit {code} (a crash?) {err}");
                refused += usize::from(code == 1);
                bytes = original;
            }
            assert!(refused > 5, "only {refused} of 19 damaged copies were refused");
        }
    }
}

/// Small files are verified by default; `--no-verify` turns that off. A byte flipped at
/// the start of a page is the case a plain open can panic on.
#[test]
fn small_files_are_verified_by_default() {
    let t = Temp::new("verify-default");
    for i in 0..200 {
        assert_eq!(driply(&t, &["put", "c", &format!("id{i}"), &format!("\"{}\"", "x".repeat(300))]).0, 0);
    }
    let valid = std::fs::read(&t.0).unwrap();
    assert!(valid.len() < 256 << 20);
    let (mut refused_default, mut crashed) = (0, 0);
    for page in 0..valid.len() / 4096 {
        let mut b = valid.clone();
        b[page * 4096] ^= 0x41;
        std::fs::write(&t.0, &b).unwrap();
        let (code, _, _) = driply(&t, &["get", "c", "id7"]);
        refused_default += usize::from(code == 1);
        crashed += usize::from(code != 0 && code != 1);
    }
    assert_eq!(crashed, 0, "a damaged file crashed the CLI under the default verification");
    assert!(refused_default > 10, "only {refused_default} damaged files were refused");
    std::fs::write(&t.0, &valid).unwrap();
    assert_eq!(driply(&t, &["get", "c", "id7"]).0, 0, "the undamaged file must open");
}

#[test]
fn indexes_from_the_command_line() {
    let t = Temp::new("indexes");
    for (id, age) in [("p1", 30), ("p2", 25), ("p3", 30), ("p4", 41)] {
        ok(&t, &["put", "people", id, &format!(r#"{{"name":"n-{id}","age":{age}}}"#)]);
    }
    let q = "from people | filter age == 30";
    assert_eq!(ok(&t, &["query", q])["scanned"], 4);
    assert!(ok(&t, &["explain", q]).as_str().unwrap().contains("ordered scan by id"));

    assert_eq!(ok(&t, &["index", "create", "people", "by_age", "age"])["state"], "ready");
    let listed = ok(&t, &["index", "list"]);
    assert_eq!(listed[0]["collection"], "people");
    assert_eq!(
        (&listed[0]["name"], &listed[0]["field"], &listed[0]["state"]),
        (&"by_age".into(), &"age".into(), &"ready".into())
    );
    assert_eq!(ok(&t, &["index", "list", "people"]).as_array().unwrap().len(), 1);
    assert_eq!(ok(&t, &["index", "list", "nobody"]).as_array().unwrap().len(), 0);

    let out = ok(&t, &["query", q]);
    assert_eq!(out["scanned"], 2, "the index reads only the matching records");
    assert_eq!((&out["rows"][0]["id"], &out["rows"][1]["id"]), (&"p1".into(), &"p3".into()));
    assert!(ok(&t, &["explain", q]).as_str().unwrap().contains("access: index by_age on field age"));
    assert_eq!(ok(&t, &["query", "from people | sort age desc | limit 1"])["rows"][0]["id"], "p4");

    // Writes after the index was created are reflected at once.
    ok(&t, &["put", "people", "p2", r#"{"age":30}"#]);
    ok(&t, &["del", "people", "p1"]);
    assert_eq!(ok(&t, &["query", &format!("{q} | count")])["count"], 2);
    let v = ok(&t, &["index", "verify"]);
    assert_eq!(v["consistent"], true);
    assert_eq!((&v["indexes"][0]["records"], &v["indexes"][0]["entries"]), (&3.into(), &3.into()));
    assert_eq!(ok(&t, &["index", "build", "people", "by_age"])["state"], "ready", "nothing left to build");

    let (code, _, stderr) = driply(&t, &["index", "create", "people", "by_age", "age"]);
    assert_eq!(code, 1);
    assert!(stderr.starts_with("error: conflict:"), "{stderr}");
    assert_eq!(driply(&t, &["index", "create", "people", "x", "id"]).0, 1, "id cannot be indexed");
    assert_eq!(driply(&t, &["index", "create", "people"]).0, 2, "usage error");

    assert_eq!(ok(&t, &["index", "drop", "people", "by_age"])["dropped"], true);
    assert_eq!(ok(&t, &["index", "drop", "people", "by_age"])["dropped"], false);
    assert_eq!(ok(&t, &["query", q])["scanned"], 3);
    assert_eq!(ok(&t, &["info"])["format_version"], 1);
}
