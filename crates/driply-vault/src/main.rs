//! `driply-vault`: keep Driply database keys in the operating system's keystore, or in a key
//! file protected by Windows DPAPI.
//!
//! Output is JSON on stdout. Errors go to stderr as `error: <code>: <message>` with exit
//! status 1 (2 for usage errors), like `driply`. Keys are never accepted as command-line
//! arguments (they would be visible to other users in the process list and kept in shell
//! history) and are never printed.

#![forbid(unsafe_code)]

use driply_core::{Db, Options};
use driply_vault::{DbKey, DpapiKeyFile, KeyFile, KeyName, KeyProvider, KeystoreKey, OsKeystore, VaultError};
use serde_json::{json, Value as Json};
use std::io::{BufRead, IsTerminal};
use std::path::Path;
use zeroize::Zeroizing;

const USAGE: &str = "\
usage: driply-vault store <name> [INPUT] [--replace]
       driply-vault store --to-dpapi-file FILE [INPUT]          (Windows)
       driply-vault check <name> [--db FILE]
       driply-vault check --dpapi-file FILE [--db FILE]
       driply-vault check --key-file FILE [--db FILE]
       driply-vault export <name> --to-key-file FILE
       driply-vault export --dpapi-file FILE --to-key-file FILE
       driply-vault remove <name> --yes
       driply-vault help

Keeps the 256-bit key of an encrypted Driply database in this machine's keystore:
Windows Credential Manager, the macOS Keychain, or the Linux Secret Service (GNOME
Keyring, KWallet). A headless Linux server usually has no Secret Service; use a key
file there (driply keygen FILE). On Windows the key can also be kept in a file that
Windows encrypts for your user account (DPAPI).

<name> is 1 to 64 characters from A-Z a-z 0-9 _ -.

INPUT, where the key comes from (one of):
  --generate          make a new random key (for a new database)
  --stdin             read 64 hex characters from standard input
  --from-key-file F   copy the key from a key file made by `driply keygen`
  (none of these)     prompt for 64 hex characters, twice, without echo

  store    Save a key under <name> in the keystore.
             --replace           allow overwriting an existing key. Every database the old
                                 key opened becomes unreadable unless you still have it.
           With --to-dpapi-file FILE, write the key to a new file instead, encrypted by
           Windows for the current user; an existing file is never overwritten.
  check    Confirm a key is there and well-formed (the key is not printed).
             --db FILE           also open that existing database with it
  export   Copy a key out of the keystore (or a DPAPI key file) into a new key file in the
           `driply keygen` format, readable by you only, to keep as a backup. That file
           holds the key IN CLEAR: keep it offline, never next to the database. An
           existing file is never overwritten.
  remove   Delete the key. Without another copy, its databases cannot be opened again.
             --yes               required: confirms you understand that

Keys are never taken from command-line arguments and never printed. Anyone who can run
programs as your OS user can read your keystore and decrypt a DPAPI key file; they
protect the key from other users and from a copied disk, not from your own programs.";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match run(&args) {
        Ok(out) => println!("{out}"),
        Err(Failure::Usage(msg)) => {
            eprintln!("error: usage: {msg}\n\n{USAGE}");
            std::process::exit(2);
        }
        Err(Failure::Vault(e)) => {
            eprintln!("error: {}: {e}", e.code());
            std::process::exit(1);
        }
    }
}

enum Failure {
    Usage(String),
    Vault(VaultError),
}

impl From<VaultError> for Failure {
    fn from(e: VaultError) -> Self {
        Failure::Vault(e)
    }
}

fn usage<T>(msg: &str) -> Result<T, Failure> {
    Err(Failure::Usage(msg.to_string()))
}

fn run(args: &[&str]) -> Result<Json, Failure> {
    match args {
        [] | ["help" | "--help" | "-h"] => {
            println!("{USAGE}");
            std::process::exit(0);
        }
        ["store", rest @ ..] => store(rest),
        ["check", rest @ ..] => check(rest),
        ["export", rest @ ..] => export(rest),
        ["remove", name, rest @ ..] => remove(name, rest),
        [cmd, ..] => usage(&format!("unknown command '{cmd}'")),
    }
}

/// Where `store` takes the key from.
enum Input<'a> {
    Prompt,
    Stdin,
    Generate,
    KeyFile(&'a str),
}

/// Where `store` puts the key.
enum Destination<'a> {
    Keystore(KeyName),
    DpapiFile(&'a str),
}

const GENERATED_WARNING: &str = "this key exists only here. If it is lost (OS reinstall, profile reset, `remove`, \
     a deleted file), databases encrypted with it cannot be opened. Keep a backup copy offline \
     (`driply-vault export`).";

fn store(rest: &[&str]) -> Result<Json, Failure> {
    let (destination, rest) = match rest {
        ["--to-dpapi-file", path, rest @ ..] => (Destination::DpapiFile(path), rest),
        ["--to-dpapi-file"] => return usage("--to-dpapi-file needs a file name"),
        [name, rest @ ..] if !name.starts_with("--") => (Destination::Keystore(KeyName::new(name)?), rest),
        _ => return usage("store needs a key name, or --to-dpapi-file FILE"),
    };
    let mut input = None;
    let mut replace = false;
    let mut i = 0;
    while i < rest.len() {
        let next = match rest[i] {
            "--generate" => Input::Generate,
            "--stdin" => Input::Stdin,
            "--from-key-file" => match rest.get(i + 1) {
                Some(path) => {
                    i += 1;
                    Input::KeyFile(path)
                }
                None => return usage("--from-key-file needs a file name"),
            },
            "--replace" if matches!(destination, Destination::Keystore(_)) => {
                replace = true;
                i += 1;
                continue;
            }
            "--replace" => return usage("a DPAPI key file is never overwritten; delete it yourself first"),
            other if !other.starts_with("--") => {
                return usage("a key is never accepted on the command line; use --stdin, the prompt or --generate")
            }
            other => return usage(&format!("unknown option '{other}' for store")),
        };
        if input.replace(next).is_some() {
            return usage("give only one of --generate, --stdin and --from-key-file");
        }
        i += 1;
    }
    let input = input.unwrap_or(Input::Prompt);
    let source = match input {
        Input::Generate => "generated",
        Input::Stdin => "stdin",
        Input::KeyFile(_) => "key file",
        Input::Prompt => "prompt",
    };
    let get_key = || -> Result<DbKey, VaultError> {
        match input {
            Input::Generate => DbKey::generate(),
            Input::Stdin => read_stdin_key(),
            Input::KeyFile(path) => KeyFile::new(path).load(),
            Input::Prompt => prompt_key(),
        }
    };

    let mut out = match destination {
        Destination::Keystore(name) => {
            // Connect before asking for anything, so a missing keystore is reported before the
            // user types a key.
            let keystore = OsKeystore::open()?;
            if !replace && keystore.contains(&name)? {
                return Err(VaultError::AlreadyExists(format!(
                    "a key named '{name}' is already in the {}. Use --replace only if no database still needs the old key",
                    keystore.kind()
                ))
                .into());
            }
            keystore.store(&name, &get_key()?, replace)?;
            json!({ "stored": name.as_str(), "keystore": keystore.kind() })
        }
        Destination::DpapiFile(path) => {
            // Checked again, atomically, when the file is created; this only avoids asking for a
            // key that could not be written.
            if Path::new(path).exists() {
                return Err(VaultError::AlreadyExists(format!("{path} already exists; it was not changed")).into());
            }
            DpapiKeyFile::create(path, &get_key()?)?;
            json!({
                "stored": path,
                "keystore": "DPAPI key file",
                "scope": "current Windows user",
                "owner_only": driply_core::owner_only::check(Path::new(path)).is_ok(),
            })
        }
    };
    out["source"] = json!(source);
    out["bytes"] = json!(driply_vault::KEY_LEN);
    if matches!(input, Input::Generate) {
        out["warning"] = json!(GENERATED_WARNING);
    }
    Ok(out)
}

fn read_stdin_key() -> Result<DbKey, VaultError> {
    let mut line = Zeroizing::new(String::new());
    std::io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|e| VaultError::Io(format!("cannot read standard input: {e}")))?;
    DbKey::from_hex(&line)
}

fn prompt_key() -> Result<DbKey, VaultError> {
    if !std::io::stdin().is_terminal() {
        return Err(VaultError::Invalid(
            "standard input is not a terminal: use --stdin to read the key from it, or --generate".into(),
        ));
    }
    let ask = |prompt: &str| -> Result<Zeroizing<String>, VaultError> {
        rpassword::prompt_password(prompt)
            .map(Zeroizing::new)
            .map_err(|e| VaultError::Io(format!("cannot read the key from the terminal: {e}")))
    };
    let first = ask("Key (64 hex characters, not shown): ")?;
    let key = DbKey::from_hex(&first)?;
    let second = ask("Same key again: ")?;
    let again = DbKey::from_hex(&second)?;
    if !key.same_as(&again) {
        return Err(VaultError::Invalid("the two entries differ; nothing was stored".into()));
    }
    Ok(key)
}

/// `--db FILE` or nothing.
fn db_option<'a>(rest: &[&'a str], command: &str) -> Result<Option<&'a str>, Failure> {
    match rest {
        [] => Ok(None),
        ["--db", path] => Ok(Some(path)),
        _ => usage(&format!("{command} takes only --db FILE after the key")),
    }
}

/// A key found by [`locate`].
struct Located<'a> {
    key: DbKey,
    describe: String,
    /// The file it came from; `None` for the keystore.
    file: Option<&'a str>,
    rest: &'a [&'a str],
}

/// The key named by `check` or `export`: `<name>`, `--dpapi-file FILE` or `--key-file FILE`.
/// The arguments after the key are returned in `Located::rest`.
fn locate<'a>(rest: &'a [&'a str], command: &str, allow_key_file: bool) -> Result<Located<'a>, Failure> {
    match rest {
        ["--dpapi-file", path, more @ ..] => {
            let file = DpapiKeyFile::new(path);
            Ok(Located { key: file.load()?, describe: file.describe(), file: Some(path), rest: more })
        }
        ["--key-file", path, more @ ..] if allow_key_file => {
            let file = KeyFile::new(path);
            Ok(Located { key: file.load()?, describe: file.describe(), file: Some(path), rest: more })
        }
        [name, more @ ..] if !name.starts_with("--") => {
            let key = KeystoreKey::new(name)?;
            // Loading parses the entry, so a wrong-length or foreign entry is reported here.
            Ok(Located { key: key.load()?, describe: key.describe(), file: None, rest: more })
        }
        _ if allow_key_file => usage(&format!("{command} needs a key name, --dpapi-file FILE or --key-file FILE")),
        _ => usage(&format!("{command} needs a key name or --dpapi-file FILE")),
    }
}

/// Whether a key file is readable by its owner only, for `check`'s output.
fn permissions(out: &mut Json, path: &str) {
    match driply_core::owner_only::check(Path::new(path)) {
        Ok(()) => out["owner_only"] = json!(true),
        Err(why) => {
            out["owner_only"] = json!(false);
            out["warning"] = json!(format!("other accounts may be able to read this key file: {why}"));
        }
    }
}

fn check(rest: &[&str]) -> Result<Json, Failure> {
    let Located { key: loaded, describe, file, rest: more } = locate(rest, "check", true)?;
    let db_path = db_option(more, "check")?;
    let mut out = json!({ "found": true, "source": describe });
    match file {
        Some(path) => {
            out["file"] = json!(path);
            permissions(&mut out, path);
        }
        None => out["name"] = json!(rest[0]),
    }
    if let Some(path) = db_path {
        if !Path::new(path).exists() {
            return Err(VaultError::NotFound(format!("database file {path} does not exist")).into());
        }
        let options = Options { create: false, encryption: Some(loaded.encryption()), ..Options::default() };
        match Db::open(path, options) {
            Ok(db) => {
                out["database"] = json!(path);
                out["opens"] = json!(true);
                out["backend"] = json!(format!("{:?}", db.backend_kind()).to_lowercase());
            }
            Err(e) => {
                return Err(VaultError::Invalid(format!(
                    "the key ({describe}) does not open {path}: {}: {e}",
                    e.code()
                ))
                .into())
            }
        }
    }
    Ok(out)
}

/// Copy a key out of the keystore or a DPAPI key file into a new, owner-only, plain key file.
fn export(rest: &[&str]) -> Result<Json, Failure> {
    let target = match rest {
        [.., "--to-key-file", path] => *path,
        _ => return usage("export needs --to-key-file FILE at the end"),
    };
    let source_args = &rest[..rest.len() - 2];
    if !matches!(source_args, [name] if !name.starts_with("--")) && !matches!(source_args, ["--dpapi-file", _]) {
        return usage("export takes a key name or --dpapi-file FILE, then --to-key-file FILE");
    }
    // Checked again, atomically, when the file is created; this only avoids reading the key
    // when it could not be written anyway.
    if Path::new(target).exists() {
        return Err(VaultError::AlreadyExists(format!("{target} already exists; it was not changed")).into());
    }
    let Located { key, describe, .. } = locate(source_args, "export", false)?;
    KeyFile::create(target, &key)?;
    let mut out =
        json!({ "exported": describe, "key_file": target, "format": "64 hexadecimal characters (driply keygen)" });
    permissions(&mut out, target);
    out["warning"] = json!(
        "this file holds the database key IN CLEAR: anyone who can read it can open the databases. \
         Keep it offline (a removable drive kept somewhere safe, or a password manager) and delete \
         this copy from the computer once it is stored there."
    );
    Ok(out)
}

fn remove(name: &str, rest: &[&str]) -> Result<Json, Failure> {
    if rest != ["--yes"] {
        return usage(
            "remove needs --yes: without another copy of the key, the databases it opens can never be read again",
        );
    }
    let keystore = OsKeystore::open()?;
    let name = KeyName::new(name)?;
    keystore.remove(&name)?;
    Ok(json!({ "removed": name.as_str(), "keystore": keystore.kind() }))
}
