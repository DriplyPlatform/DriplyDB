//! `driply`: command-line access to a Driply workspace database.
//!
//! Output is JSON on stdout. Errors go to stderr as `error: <code>: <message>`
//! with exit status 1 (2 for usage errors).

#![forbid(unsafe_code)]

mod import;

use driply_core::{
    now_ms, BackendKind, Db, Encryption, Error, IndexInfo, IndexOptions, Options, Read, Result, StateRead, StreamRead,
    Task, TaskStatus, Value,
};
use driply_memory::{ContextRequest, Kind, MemoryRecord};
use driply_ql::{ExecOptions, Params};
use serde_json::{json, Value as Json};
use std::io::Write;

const USAGE: &str = "\
usage: driply [--backend redb|sqlite|lmdb] [--cache-mib N] [--verify | --no-verify] [--no-owner-only] [--key-file FILE | --passphrase-env VAR] <DB> <command> [args]
       driply keygen <key-file>

--backend chooses the engine for a NEW database (default redb). An existing
file always opens with the engine that wrote it.

--cache-mib sets the page cache of redb and SQLite in MiB (default 32). More helps
reads when the hot data is bigger than the cache; it costs that much memory.

Opening checks every page of an existing redb file smaller than 256 MiB (a few
tenths of a second at most), so a damaged file is refused with an error instead of
possibly crashing the process. --verify does the same for a file of any size (about
1.3 s per GiB when the file is in the OS cache, disk speed otherwise); --no-verify
skips it. Other engines ignore these flags.

Encryption at rest. Giving --key-file or --passphrase-env creates a NEW database
encrypted, and is required to open an encrypted one. A key file holds 32 raw bytes
or 64 hex characters (make one with `keygen`). The passphrase is read from the named
environment variable, never from the command line, where other users could see it.
Values are encrypted; record IDs, collection and stream names are not.

Files Driply creates (a new database, its backups, key files) are readable and
writable by you only: mode 0600 on Unix; on Windows only your account and SYSTEM.
Existing files keep their permissions. --no-owner-only creates databases and
backups with the folder's default permissions instead (key files stay owner-only).

records
  put <collection> <id> <value>          insert or replace; prints the new version
  get <collection> <id>
  del <collection> <id>
  scan <collection> [limit]
  query <driplyql> [name=value ...]      e.g. query 'from people | filter age > $min' min=21
  explain <driplyql> [name=value ...]

indexes (one field each; they make `filter` and `sort ... | limit` on that field fast)
  index create <collection> <name> <field> [--reveal-values]
                                         declare and build. In an ENCRYPTED database the
                                         indexed field's values are stored unencrypted
                                         (inside storage keys) and --reveal-values is
                                         required to accept that
  index build <collection> <name>        finish a build that was interrupted
  index drop <collection> <name>
  index list [collection]
  index verify                           check every index against its records; exit
                                         status 1 if one does not match

events
  append <stream> <event-id> <value>     idempotent on event-id
  events <stream> [after-seq] [limit]
  pending <stream> <consumer> [limit]    events the consumer has not acknowledged
  ack <stream> <consumer> <seq>
  trim <stream> <through-seq>            refuses if a consumer still needs the data

agent state
  checkpoint <agent> <expected-version> <value>   compare-and-set; 0 = no checkpoint yet
  state <agent>
  task create <id> <value>
  task lease <id> <worker> <ttl-ms> [intent]      prints the fencing token
  task finish <id> <fencing-token> <completed|failed|uncertain> [outcome]
  task reconcile <id> <pending|completed|failed> [outcome]
  task get <id>

memory
  remember <id> <scope> <kind> <content> [source-ref ...]
  recall <scope> <query> [limit]
  context <scope> <query> <token-budget>
  forget <id>

admin
  info
  backup <dest-file> [--to-key-file FILE | --to-passphrase-env VAR | --to-plaintext]
                                         copy; by default under the same key. The options
                                         encrypt a plaintext database, use a NEW data key,
                                         or (--to-plaintext) deliberately write an
                                         UNENCRYPTED copy
  rekey --to-key-file FILE | --to-passphrase-env VAR
                                         change who can open the file; not revocation, see
                                         docs/adr/0003-encryption-at-rest.md
  keygen <key-file>                      write a new random key (this one needs no database)
  import <source-file> <collection> [options]
                                         bring in a JSON Lines, JSON array, CSV or SQLite
                                         file: restartable, verified; `import --help` lists
                                         the options

<value> is parsed as JSON when it is valid JSON, otherwise taken as a plain string.";

fn to_json(v: &Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Bool(b) => json!(b),
        Value::Int(i) => json!(i),
        Value::Float(f) => json!(f),
        Value::Str(s) => json!(s),
        Value::Bytes(b) => json!({ "$bytes": b.iter().map(|x| format!("{x:02x}")).collect::<String>() }),
        Value::List(items) => Json::Array(items.iter().map(to_json).collect()),
        Value::Map(m) => Json::Object(m.iter().map(|(k, v)| (k.clone(), to_json(v))).collect()),
    }
}

fn from_json(j: Json) -> Result<Value> {
    Ok(match j {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Int(i),
            None => Value::Float(n.as_f64().ok_or_else(|| Error::invalid("number out of range"))?),
        },
        Json::String(s) => Value::Str(s),
        Json::Array(items) => Value::List(items.into_iter().map(from_json).collect::<Result<_>>()?),
        Json::Object(m) => Value::Map(m.into_iter().map(|(k, v)| Ok((k, from_json(v)?))).collect::<Result<_>>()?),
    })
}

/// JSON if it parses as JSON, otherwise the text itself.
fn parse_value(text: &str) -> Result<Value> {
    match serde_json::from_str::<Json>(text) {
        Ok(j) => from_json(j),
        Err(_) => Ok(Value::Str(text.to_string())),
    }
}

fn num<T: std::str::FromStr>(what: &str, text: &str) -> Result<T> {
    text.parse().map_err(|_| Error::invalid(format!("{what} must be a non-negative integer, got {text:?}")))
}

fn task_json(t: &Task) -> Json {
    json!({
        "id": t.id, "version": t.version, "status": t.status.as_str(),
        "fencing_token": t.fencing_token, "owner": t.owner, "lease_expires_ms": t.lease_expires_ms,
        "payload": to_json(&t.payload), "intent": to_json(&t.intent), "outcome": to_json(&t.outcome),
    })
}

fn memory_json(m: &MemoryRecord) -> Json {
    json!({
        "memory_id": m.memory_id, "owner_id": m.owner_id, "scope": m.scope, "kind": m.kind.as_str(),
        "content": m.content, "content_ref": m.content_ref, "created_at": m.created_at,
        "observed_at": m.observed_at, "expires_at": m.expires_at, "source_refs": m.source_refs,
        "confidence": m.confidence, "verification_status": m.verification_status,
        "embedding_model_id": m.embedding_model_id, "version": m.version,
    })
}

fn query_params(args: &[&str]) -> Result<Params> {
    args.iter()
        .map(|a| {
            let (name, value) = a
                .split_once('=')
                .ok_or_else(|| Error::invalid(format!("parameter {a:?} must look like name=value")))?;
            Ok((name.to_string(), parse_value(value)?))
        })
        .collect()
}

enum Outcome {
    Json(Json),
    Text(String),
    Usage,
}

fn run(db: &Db, cmd: &str, args: &[&str]) -> Result<Outcome> {
    let opt = |i: usize| args.get(i).copied();
    let value_at = |i: usize| opt(i).map_or(Ok(Value::Null), parse_value);
    let out = match (cmd, args) {
        ("put", [c, id, v]) => json!({ "version": db.put(c, id, &parse_value(v)?)? }),
        ("get", [c, id]) => match db.get(c, id)? {
            Some(r) => json!({ "id": r.id, "version": r.version, "value": to_json(&r.value) }),
            None => Json::Null,
        },
        ("del", [c, id]) => json!({ "deleted": db.delete(c, id)? }),
        ("scan", [c, ..]) if args.len() <= 2 => {
            let limit = opt(1).map_or(Ok(100), |s| num("limit", s))?;
            let rows = db.read()?.scan(c, None, limit)?;
            Json::Array(
                rows.iter().map(|r| json!({ "id": r.id, "version": r.version, "value": to_json(&r.value) })).collect(),
            )
        }
        ("query", [text, rest @ ..]) => {
            let out = driply_ql::run(&db.read()?, text, &query_params(rest)?, &ExecOptions::default())?;
            match out.count {
                Some(n) => json!({ "count": n, "scanned": out.scanned }),
                None => json!({
                    "rows": out.rows.iter().map(|r| {
                        let mut m = serde_json::Map::new();
                        m.insert("id".into(), json!(r.id));
                        m.insert("_version".into(), json!(r.version));
                        for (k, v) in &r.fields {
                            m.entry(k.clone()).or_insert_with(|| to_json(v));
                        }
                        Json::Object(m)
                    }).collect::<Vec<_>>(),
                    "scanned": out.scanned,
                }),
            }
        }
        ("explain", [text, rest @ ..]) => {
            let query = driply_ql::parse(text)?;
            let plan = driply_ql::explain(&db.read()?, &query, &query_params(rest)?, &ExecOptions::default())?;
            return Ok(Outcome::Text(plan));
        }

        ("index", ["create", c, name, field, rest @ ..]) if matches!(rest, [] | ["--reveal-values"]) => {
            let options = IndexOptions { reveal_values_in_encrypted_file: !rest.is_empty() };
            db.create_index(c, name, field, &options)?;
            json!({ "created": name, "collection": c, "field": field, "state": "ready" })
        }
        ("index", ["build", c, name]) => {
            db.build_index(c, name)?;
            json!({ "built": name, "collection": c, "state": "ready" })
        }
        ("index", ["drop", c, name]) => json!({ "dropped": db.drop_index(c, name)? }),
        ("index", ["list", ..]) if args.len() <= 2 => {
            let r = db.read()?;
            let collections = match opt(1) {
                Some(c) => vec![c.to_string()],
                None => r.collections()?,
            };
            let mut all: Vec<IndexInfo> = Vec::new();
            for c in &collections {
                all.extend(driply_core::IndexRead::indexes(&r, c)?);
            }
            Json::Array(
                all.iter()
                    .map(|i| json!({ "collection": i.collection, "name": i.name, "field": i.field, "state": i.state.as_str() }))
                    .collect(),
            )
        }
        ("index", ["verify"]) => {
            let checks = db.verify_indexes()?;
            if let Some(bad) = checks.iter().find(|c| !c.is_consistent()) {
                return Err(Error::corrupt(format!(
                    "index {}.{} does not match its records: {} records without their entry, {} entries without their record ({}). Drop it and create it again",
                    bad.collection,
                    bad.name,
                    bad.missing,
                    bad.stale,
                    bad.examples.join("; ")
                )));
            }
            json!({
                "consistent": true,
                "indexes": checks.iter().map(|c| json!({
                    "collection": c.collection, "name": c.name, "state": c.state.as_str(),
                    "records": c.records, "entries": c.entries,
                })).collect::<Vec<_>>(),
            })
        }

        ("append", [s, id, v]) => {
            let a = db.append(s, id, &parse_value(v)?)?;
            json!({ "seq": a.seq, "duplicate": a.duplicate })
        }
        ("events", [s, ..]) if args.len() <= 3 => {
            let after = opt(1).map_or(Ok(0), |x| num("after-seq", x))?;
            let limit = opt(2).map_or(Ok(100), |x| num("limit", x))?;
            let r = db.read()?;
            json!({
                "head": r.stream_head(s)?,
                "events": r.events(s, after, limit)?.iter()
                    .map(|e| json!({ "seq": e.seq, "event_id": e.event_id, "payload": to_json(&e.payload) }))
                    .collect::<Vec<_>>(),
            })
        }
        ("pending", [s, consumer, ..]) if args.len() <= 3 => {
            let limit = opt(2).map_or(Ok(100), |x| num("limit", x))?;
            let r = db.read()?;
            json!({
                "offset": r.consumer_offset(s, consumer)?,
                "events": r.pending(s, consumer, limit)?.iter()
                    .map(|e| json!({ "seq": e.seq, "event_id": e.event_id, "payload": to_json(&e.payload) }))
                    .collect::<Vec<_>>(),
            })
        }
        ("ack", [s, consumer, seq]) => {
            let seq = num("seq", seq)?;
            json!({ "offset": db.update(|tx| tx.ack(s, consumer, seq))? })
        }
        ("trim", [s, through]) => {
            let through = num("through-seq", through)?;
            json!({ "deleted": db.update(|tx| tx.trim(s, through, false))? })
        }

        ("checkpoint", [agent, expected, v]) => {
            json!({ "version": db.checkpoint(agent, num("expected-version", expected)?, &parse_value(v)?)? })
        }
        ("state", [agent]) => match db.read()?.checkpoint_get(agent)? {
            Some(c) => json!({ "agent": c.agent, "version": c.version, "payload": to_json(&c.payload) }),
            None => Json::Null,
        },
        ("task", ["create", id, v]) => task_json(&db.update(|tx| tx.task_create(id, &parse_value(v)?))?),
        ("task", ["lease", id, worker, ttl, ..]) if args.len() <= 5 => {
            let (ttl, intent) = (num("ttl-ms", ttl)?, value_at(4)?);
            task_json(&db.update(|tx| tx.task_lease(id, worker, ttl, now_ms(), &intent))?)
        }
        ("task", ["finish", id, token, status, ..]) if args.len() <= 5 => {
            let (token, status, outcome) = (num("fencing-token", token)?, TaskStatus::parse(status)?, value_at(4)?);
            task_json(&db.update(|tx| tx.task_finish(id, token, status, &outcome))?)
        }
        ("task", ["reconcile", id, status, ..]) if args.len() <= 4 => {
            let (status, outcome) = (TaskStatus::parse(status)?, value_at(3)?);
            task_json(&db.update(|tx| tx.task_reconcile(id, status, &outcome))?)
        }
        ("task", ["get", id]) => db.read()?.task(id)?.as_ref().map_or(Json::Null, task_json),

        ("remember", [id, scope, kind, content, refs @ ..]) => {
            let mut m = MemoryRecord::new(id, "cli", scope, Kind::parse(kind)?, content, now_ms());
            m.source_refs = refs.iter().map(|s| s.to_string()).collect();
            json!({ "version": db.update(|tx| driply_memory::remember(tx, &m))? })
        }
        ("recall", [scope, query, ..]) if args.len() <= 3 => {
            let limit = opt(2).map_or(Ok(10), |x| num("limit", x))?;
            let r = driply_memory::recall(&db.read()?, query, scope, limit, now_ms())?;
            json!({
                "hits": r.hits.iter().map(|h| json!({ "score": h.score, "memory": memory_json(&h.record) })).collect::<Vec<_>>(),
                "scanned": r.scanned,
                "scan_truncated": r.scan_truncated,
            })
        }
        ("context", [scope, query, budget]) => {
            let req =
                ContextRequest { query: query.to_string(), scope: scope.to_string(), now_ms: now_ms(), max_items: 50 };
            let c = driply_memory::context(&db.read()?, &req, num("token-budget", budget)?)?;
            json!({
                "items": c.items.iter().map(|i| json!({
                    "memory_id": i.memory_id, "content": i.content, "truncated": i.truncated,
                    "estimated_tokens": i.estimated_tokens, "score": i.score, "kind": i.kind.as_str(),
                    "source_refs": i.source_refs, "confidence": i.confidence,
                    "verification_status": i.verification_status, "observed_at": i.observed_at,
                })).collect::<Vec<_>>(),
                "budget_tokens": c.budget_tokens,
                "estimated_tokens_used": c.estimated_tokens_used,
                "tokens_are_estimates": c.tokens_are_estimates,
                "omitted_for_budget": c.omitted_for_budget,
                "duplicates_removed": c.duplicates_removed,
                "scan_truncated": c.scan_truncated,
            })
        }
        ("forget", [id]) => json!({ "deleted": db.update(|tx| driply_memory::forget(tx, id))? }),

        ("info", []) => {
            let i = db.info()?;
            json!({
                "format_version": i.format_version, "backend": i.backend, "workspace": i.workspace,
                "catalog_version": i.catalog_version, "logical_bytes": i.logical_bytes,
                "disk_bytes": i.disk_bytes, "encrypted": i.encrypted, "collections": i.collections,
                "streams": i.streams,
            })
        }
        ("backup", [dest]) => json!({ "pairs_copied": db.backup(dest)? }),

        // Test helper for crash-recovery tests: one durable commit per record,
        // printing each ID only after its commit has been acknowledged.
        ("ack-writer", [start, count]) => {
            let (start, count): (u64, u64) = (num("start", start)?, num("count", count)?);
            let mut stdout = std::io::stdout().lock();
            for i in start..start + count {
                let id = format!("w{i:08}");
                db.update(|tx| {
                    tx.put("crash", &id, &Value::Int(i as i64))?;
                    tx.append("crash_log", &id, &Value::Int(i as i64))?;
                    Ok(())
                })?;
                writeln!(stdout, "{id}").and_then(|_| stdout.flush())?;
            }
            return Ok(Outcome::Text(String::new()));
        }
        _ => return Ok(Outcome::Usage),
    };
    Ok(Outcome::Json(out))
}

fn fatal(msg: impl std::fmt::Display) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2);
}

/// A key file holds 32 raw bytes, or 64 hexadecimal characters (surrounding
/// whitespace allowed). Contents are never echoed in errors.
fn key_from_file(path: &str) -> Result<Encryption> {
    let bytes = std::fs::read(path).map_err(|e| Error::Io(format!("cannot read key file {path}: {e}")))?;
    let text = String::from_utf8_lossy(&bytes);
    let hex = text.trim();
    let key: [u8; 32] = if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut k = [0u8; 32];
        for (i, byte) in k.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap_or(0);
        }
        k
    } else if bytes.len() == 32 {
        bytes.as_slice().try_into().unwrap_or([0; 32])
    } else {
        return Err(Error::invalid(format!(
            "key file {path} must hold 32 raw bytes or 64 hexadecimal characters (make one with: driply keygen {path})"
        )));
    };
    Ok(Encryption::raw_key(key))
}

fn passphrase_from_env(var: &str) -> Result<Encryption> {
    match std::env::var(var) {
        Ok(p) if !p.is_empty() => Ok(Encryption::passphrase(p)),
        Ok(_) => Err(Error::invalid(format!("environment variable {var} is empty"))),
        Err(_) => Err(Error::invalid(format!("environment variable {var} is not set"))),
    }
}

/// Write a new random key as 64 hex characters. Refuses to overwrite. The file is
/// created readable and writable by its owner only (Unix 0600; Windows: the current
/// user and SYSTEM, nothing inherited), whatever --no-owner-only says: a key file
/// others can read defeats the encryption.
fn keygen(path: &str) -> Result<Outcome> {
    let mut key = [0u8; 32];
    getrandom::fill(&mut key).map_err(|e| Error::Io(format!("operating system random source failed: {e}")))?;
    let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
    let mut file = driply_core::owner_only::create_new(std::path::Path::new(path))
        .map_err(|e| Error::Io(format!("cannot create {path}: {e}")))?;
    file.write_all(hex.as_bytes()).map_err(|e| Error::Io(format!("cannot write {path}: {e}")))?;
    Ok(Outcome::Json(json!({ "key_file": path, "bytes": 32 })))
}

/// `--to-key-file FILE` or `--to-passphrase-env VAR`.
fn new_key(args: &[&str]) -> Option<Result<Encryption>> {
    match args {
        ["--to-key-file", path] => Some(key_from_file(path)),
        ["--to-passphrase-env", var] => Some(passphrase_from_env(var)),
        _ => None,
    }
}

/// Files smaller than this are verified on open unless --no-verify is given. At about
/// 1.3 s per GiB, 256 MiB costs a few tenths of a second (docs/threat-model.md T28).
const VERIFY_BY_DEFAULT_BELOW: u64 = 256 * 1024 * 1024;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut args: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut options = Options::default();
    let mut verify: Option<bool> = None;
    // Leading flags, in any order.
    loop {
        if let Some(&flag @ ("--verify" | "--no-verify")) = args.first() {
            verify = Some(flag == "--verify");
            args.drain(..1);
            continue;
        }
        if args.first() == Some(&"--no-owner-only") {
            options.owner_only = false;
            args.drain(..1);
            continue;
        }
        match args.first().copied() {
            Some("--backend") => match args.get(1).map(|v| BackendKind::parse(v)) {
                Some(Ok(kind)) => options.backend = kind,
                Some(Err(e)) => fatal(e),
                None => fatal(format!("--backend needs a value\n\n{USAGE}")),
            },
            Some("--cache-mib") => match args.get(1).and_then(|v| v.parse::<usize>().ok()) {
                Some(mib) if (1..=65_536).contains(&mib) => options.cache_bytes = mib << 20,
                _ => fatal("--cache-mib needs a whole number of MiB between 1 and 65536"),
            },
            Some(flag @ ("--key-file" | "--passphrase-env")) => {
                if options.encryption.is_some() {
                    fatal("give only one of --key-file and --passphrase-env");
                }
                let Some(value) = args.get(1) else { fatal(format!("{flag} needs a value")) };
                let loaded = if flag == "--key-file" { key_from_file(value) } else { passphrase_from_env(value) };
                match loaded {
                    Ok(enc) => options.encryption = Some(enc),
                    Err(e) => fatal(e),
                }
            }
            _ => break,
        }
        args.drain(..2);
    }
    if let ["keygen", path] = args.as_slice() {
        match keygen(path) {
            Ok(Outcome::Json(j)) => println!("{}", serde_json::to_string_pretty(&j).unwrap_or_default()),
            Ok(_) => {}
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
        return;
    }
    if args.len() < 2 || matches!(args[0], "-h" | "--help" | "help") {
        eprintln!("{USAGE}");
        std::process::exit(2);
    }
    options.verify_on_open = verify
        .unwrap_or_else(|| std::fs::metadata(args[0]).is_ok_and(|m| m.is_file() && m.len() < VERIFY_BY_DEFAULT_BELOW));
    if args[1] == "import" {
        if matches!(args.get(2), Some(&"--help" | &"-h")) {
            println!("{}", import::USAGE);
            return;
        }
        std::process::exit(import::run(args[0], options, &args[2..]));
    }
    let result = Db::open(args[0], options).and_then(|mut db| match (args[1], &args[2..]) {
        ("rekey", rest) => match new_key(rest) {
            Some(Ok(key)) => db.rekey(key).map(|()| Outcome::Json(json!({ "rekeyed": true }))),
            Some(Err(e)) => Err(e),
            None => Ok(Outcome::Usage),
        },
        ("backup", [dest, rest @ ..]) if !rest.is_empty() => {
            let target = if rest == ["--to-plaintext"] { Some(Ok(None)) } else { new_key(rest).map(|r| r.map(Some)) };
            match target {
                Some(Ok(enc)) => db.backup_with(dest, enc).map(|n| Outcome::Json(json!({ "pairs_copied": n }))),
                Some(Err(e)) => Err(e),
                None => Ok(Outcome::Usage),
            }
        }
        (cmd, rest) => run(&db, cmd, rest),
    });
    match result {
        Ok(Outcome::Json(j)) => println!("{}", serde_json::to_string_pretty(&j).unwrap_or_default()),
        Ok(Outcome::Text(t)) => print!("{t}"),
        Ok(Outcome::Usage) => {
            eprintln!("invalid command or arguments\n\n{USAGE}");
            std::process::exit(2);
        }
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    }
}
