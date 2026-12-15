//! `driply-studio`: browse one Driply database file in a web browser, read-only.

#![forbid(unsafe_code)]

use driply_studio::{demo, key_from_file, open_read_only, passphrase_from_env, start, Limits, OpenOptions};
use std::path::PathBuf;

const USAGE: &str = "\
usage: driply-studio [options] <DB-FILE>
       driply-studio --demo [--port N]

Opens the database READ-ONLY and serves a page on 127.0.0.1 (this computer only).
Open the link it prints: it carries a random access token, new on every start.
Stop with Ctrl+C.

options
  --port N                  listen on this port (default: any free port)
  --key-file FILE           key of an encrypted database (32 raw bytes or 64 hex digits)
  --passphrase-env VAR      passphrase of an encrypted database, read from this
                            environment variable (never typed on the command line)
  --verify | --no-verify    check every page of the file before serving it. On by
                            default for files under 256 MiB
  --demo                    create a temporary database with sample data and browse it

The database must not be open in another program while Studio runs (redb allows
one writer process, and Studio's read-only open is refused while it is open).
Studio supports redb files (the default engine); SQLite and LMDB files are refused.";

const VERIFY_BY_DEFAULT_BELOW: u64 = 256 * 1024 * 1024;

fn fatal(msg: impl std::fmt::Display) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2);
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut port: u16 = 0;
    let mut opts = OpenOptions::default();
    let mut verify: Option<bool> = None;
    let mut demo_mode = false;
    let mut file: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        let value = |i: usize| args.get(i + 1).cloned().unwrap_or_else(|| fatal(format!("{} needs a value", args[i])));
        match args[i].as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                return;
            }
            "--demo" => demo_mode = true,
            "--verify" => verify = Some(true),
            "--no-verify" => verify = Some(false),
            "--port" => {
                port = value(i).parse().unwrap_or_else(|_| fatal("--port needs a number between 0 and 65535"));
                i += 1;
            }
            flag @ ("--key-file" | "--passphrase-env") => {
                if opts.encryption.is_some() {
                    fatal("give only one of --key-file and --passphrase-env");
                }
                let v = value(i);
                let loaded = if flag == "--key-file" { key_from_file(&v) } else { passphrase_from_env(&v) };
                opts.encryption = Some(loaded.unwrap_or_else(|e| fatal(e)));
                i += 1;
            }
            other if other.starts_with('-') => fatal(format!("unknown option {other}\n\n{USAGE}")),
            other => {
                if file.replace(other.to_string()).is_some() {
                    fatal(format!("give one database file\n\n{USAGE}"));
                }
            }
        }
        i += 1;
    }

    let path: PathBuf = match (demo_mode, file) {
        (true, None) => {
            let p = std::env::temp_dir().join(format!("driply-studio-demo-{}.drip", std::process::id()));
            let _ = std::fs::remove_file(&p);
            demo::create(&p).unwrap_or_else(|e| fatal(format!("cannot create the demo database: {e}")));
            eprintln!("demo database: {} (a temporary file; delete it when done)", p.display());
            p
        }
        (true, Some(_)) => fatal("--demo takes no database file"),
        (false, Some(f)) => PathBuf::from(f),
        (false, None) => fatal(USAGE),
    };
    opts.verify = verify.unwrap_or_else(|| std::fs::metadata(&path).is_ok_and(|m| m.len() < VERIFY_BY_DEFAULT_BELOW));

    let db = match open_read_only(&path, &opts) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    };
    let label = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let running = match start(db, label, port, Limits::default()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    };
    println!("Driply Studio (read-only) is serving {}", path.display());
    println!();
    println!("    {}", running.url());
    println!();
    println!("Open that link in your browser. Anyone on this computer who has the link can read");
    println!("the database while Studio runs, so do not share it. Press Ctrl+C to stop.");
    running.wait();
}
