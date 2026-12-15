//! Helpers shared by the import tests.
#![allow(dead_code)]

use driply_core::{BackendKind, Db, Options, Read, Value};
use std::path::{Path, PathBuf};

/// A directory under the system temp folder, removed when dropped.
pub struct Dir(pub PathBuf);

impl Dir {
    pub fn new(name: &str) -> Dir {
        let p = std::env::temp_dir().join(format!("driply-import-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
    pub fn path(&self, file: &str) -> PathBuf {
        self.0.join(file)
    }
    pub fn write(&self, file: &str, bytes: impl AsRef<[u8]>) -> PathBuf {
        let p = self.path(file);
        std::fs::write(&p, bytes).unwrap();
        p
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn backends() -> Vec<BackendKind> {
    vec![BackendKind::Redb, BackendKind::Sqlite, BackendKind::Lmdb]
}

pub fn open(path: &Path, backend: BackendKind) -> Db {
    Db::open(path, Options { backend, ..Default::default() }).unwrap()
}

/// Every record of a collection, in ID order.
pub fn dump(db: &Db, collection: &str) -> Vec<(String, Value)> {
    let r = db.read().unwrap();
    let mut out: Vec<(String, Value)> = Vec::new();
    loop {
        let page = r.scan(collection, out.last().map(|(id, _)| id.as_str()), 1000).unwrap();
        if page.is_empty() {
            return out;
        }
        out.extend(page.into_iter().map(|rec| (rec.id, rec.value)));
    }
}

/// JSON Lines with `rows` records: `{"id":"k000001","n":1,"name":"name 1","tags":["a","b"],"score":0.5}`.
pub fn jsonl(rows: u64) -> String {
    let mut s = String::new();
    for i in 1..=rows {
        s.push_str(&format!(
            "{{\"id\":\"k{i:06}\",\"n\":{i},\"name\":\"name {i}\",\"tags\":[\"a\",\"b\"],\"score\":{}.5}}\n",
            i % 7
        ));
    }
    s
}

/// The record `jsonl` writes for row `i`.
pub fn jsonl_value(i: u64) -> Value {
    Value::map([
        ("id", Value::Str(format!("k{i:06}"))),
        ("n", Value::Int(i as i64)),
        ("name", Value::Str(format!("name {i}"))),
        ("tags", Value::List(vec![Value::from("a"), Value::from("b")])),
        ("score", Value::Float((i % 7) as f64 + 0.5)),
    ])
}
