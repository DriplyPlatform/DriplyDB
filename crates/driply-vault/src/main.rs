//! `driply-vault`: keep Driply database keys in the operating system's keystore.
//!
//! Output is JSON on stdout. Errors go to stderr as `error: <code>: <message>` with exit
//! status 1 (2 for usage errors), like `driply`. Keys are never accepted as command-line
//! arguments (they would be visible to other users in the process list and kept in shell
//! history) and are never printed.

#![forbid(unsafe_code)]

use driply_core::{Db, Options};
use driply_vault::{DbKey, KeyFile, KeyName, KeyProvider, KeystoreKey, OsKeystore, VaultError};
use serde_json::{json, Value as Json};
use std::io::{BufRead, IsTerminal};
use zeroize::Zeroizing;

const USAGE: &str = "\
usage: driply-vault store <name> (--generate | --stdin | --from-key-file FILE) [--replace]
       driply-vault store <name>                 (prompts for the key, without echo)
       driply-vault check <name> [--db FILE]
       driply-vault remove <name> --yes
       driply-vault help

Keeps the 256-bit key of an encrypted Driply database in this machine's keystore:
Windows Credential Manager, the macOS Keychain, or the Linux Secret Service (GNOME
Keyring, KWallet). A headless Linux server usually has no Secret Service; use a key
file there (driply keygen FILE).

<name> is 1 to 64 characters from A-Z a-z 0-9 _ -.

  store    Save a key under <name>.
             --generate          make a new random key (for a new database)
             --stdin             read 64 hex characters from standard input
             --from-key-file F   copy the key from a key file made by `driply keygen`
             (none of these)     prompt for 64 hex characters, twice, without echo
             --replace           allow overwriting an existing key. Every database the old
                                 key opened becomes unreadable unless you still have it.
  check    Confirm a key is stored and well-formed (the key is not printed).
             --db FILE           also open that existing database with it
  remove   Delete the key. Without another copy, its databases cannot be opened again.
             --yes               required: confirms you understand that

Keys are never taken from command-line arguments and never printed. Anyone who can run
programs as your OS user can read your keystore; it protects the key from other users
and from a copied disk, not from your own programs.";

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
        ["store", name, rest @ ..] => store(name, rest),
        ["check", name, rest @ ..] => check(name, rest),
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

fn store(name: &str, rest: &[&str]) -> Result<Json, Failure> {
    let name = KeyName::new(name)?;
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
            "--replace" => {
                replace = true;
                i += 1;
                continue;
            }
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

    // Connect before asking for anything, so a missing keystore is reported before the user
    // types a key.
    let keystore = OsKeystore::open()?;
    if !replace && keystore.contains(&name)? {
        return Err(VaultError::AlreadyExists(format!(
            "a key named '{name}' is already in the {}. Use --replace only if no database still needs the old key",
            keystore.kind()
        ))
        .into());
    }
    let (key, source) = match input {
        Input::Generate => (DbKey::generate()?, "generated"),
        Input::Stdin => (read_stdin_key()?, "stdin"),
        Input::KeyFile(path) => (KeyFile::new(path).load()?, "key file"),
        Input::Prompt => (prompt_key()?, "prompt"),
    };
    keystore.store(&name, &key, replace)?;
    let mut out = json!({
        "stored": name.as_str(),
        "keystore": keystore.kind(),
        "source": source,
        "bytes": driply_vault::KEY_LEN,
    });
    if matches!(input, Input::Generate) {
        out["warning"] = json!(
            "this key exists only in this keystore. If it is lost (OS reinstall, profile reset, `remove`), \
             databases encrypted with it cannot be opened. Keep a backup copy somewhere safe."
        );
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

fn check(name: &str, rest: &[&str]) -> Result<Json, Failure> {
    let db_path = match rest {
        [] => None,
        ["--db", path] => Some(*path),
        _ => return usage("check takes only --db FILE"),
    };
    let key = KeystoreKey::new(name)?;
    // Loading parses the entry, so a wrong-length or foreign entry is reported here.
    let loaded = key.load()?;
    let mut out = json!({ "name": key.name().as_str(), "found": true, "source": key.describe() });
    if let Some(path) = db_path {
        if !std::path::Path::new(path).exists() {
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
                return Err(
                    VaultError::Invalid(format!("the key '{name}' does not open {path}: {}: {e}", e.code())).into()
                )
            }
        }
    }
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
