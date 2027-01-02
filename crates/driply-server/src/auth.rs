//! Server key, API tokens and the rules of who may do what.
//!
//! **Server key** (design section 9): one file of 32 random bytes, owner-only, the same
//! on every node of a cluster. The server refuses to start if anyone but the owner can
//! read it. Separate keys are derived from it per purpose; today only the token-hash
//! key is used (encryption of workspace files and of the Raft log is not wired yet).
//!
//! **Tokens** (section 7): `drp_<id>_<secret>`. The 12-character ID is public (logs,
//! audit, lookups); the 43-character secret is 256 random bits, shown once. The system
//! state stores HMAC-SHA-256(token-hash key, secret), never the secret; a presented
//! secret is checked with a constant-time comparison.
//!
//! **Roles**: `reader` reads; `writer` reads and writes; `admin` is a writer (nothing
//! more is defined for it yet); `operator` is server-wide and is accepted only on the
//! private listener. An **agent-scoped** token is a writer narrowed to a list of agent
//! IDs: it may write those agents' checkpoints, lease tasks as those workers and read
//! those agents' checkpoints, and nothing else (default deny).

use crate::system::{hex, TokenRecord};
use crate::{GroupStateMachine, Op, Role, SYSTEM_WORKSPACE};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::io::{self, Write};
use std::path::Path;

type HmacSha256 = Hmac<Sha256>;

const ALPHABET: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
pub const TOKEN_ID_LEN: usize = 12;
pub const TOKEN_SECRET_LEN: usize = 43;

/// The cluster's server key, and the keys derived from it.
#[derive(Clone)]
pub struct ServerKey {
    token_hash: [u8; 32],
    at_rest: crate::at_rest::AtRest,
}

impl std::fmt::Debug for ServerKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ServerKey(..)")
    }
}

/// A 32-byte key for `purpose`, derived from the server key with HMAC-SHA256.
pub(crate) fn derive(master: &[u8], purpose: &str) -> [u8; 32] {
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(master).expect("HMAC takes any key length");
    mac.update(b"driply-server key derivation v1\0");
    mac.update(purpose.as_bytes());
    mac.finalize().into_bytes().into()
}

/// Fill `buf` from the operating system's random source.
pub fn random_bytes(buf: &mut [u8]) -> io::Result<()> {
    getrandom::fill(buf).map_err(|e| io::Error::other(e.to_string()))
}

/// `n` random characters from the 62-character alphabet, without bias.
fn random_base62(n: usize) -> io::Result<String> {
    let mut out = String::with_capacity(n);
    while out.len() < n {
        let mut buf = [0u8; 64];
        random_bytes(&mut buf)?;
        for b in buf {
            // 248 = 4 * 62: values above would make some characters more likely.
            if b < 248 && out.len() < n {
                out.push(ALPHABET[(b % 62) as usize] as char);
            }
        }
    }
    Ok(out)
}

impl ServerKey {
    /// Create a new key file, owner-only. Fails if the file exists.
    pub fn generate(path: &Path) -> io::Result<()> {
        let mut key = [0u8; 32];
        random_bytes(&mut key)?;
        let mut file = driply_storage::owner_only::create_new(path)?;
        file.write_all(&key)?;
        file.sync_all()
    }

    /// Load the key file, refusing one that anyone but its owner can read.
    pub fn load(path: &Path) -> io::Result<ServerKey> {
        driply_storage::owner_only::check(path).map_err(|why| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("the server key file must be readable by its owner only; refusing to start: {why}"),
            )
        })?;
        let bytes = std::fs::read(path)?;
        if bytes.len() != 32 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "the server key file must hold exactly 32 bytes"));
        }
        Ok(ServerKey::from_bytes(&bytes))
    }

    /// From raw key bytes (tests).
    pub fn from_bytes(master: &[u8]) -> ServerKey {
        ServerKey { token_hash: derive(master, "token-hash"), at_rest: crate::at_rest::AtRest::from_master(master) }
    }

    /// The keys this node encrypts its files with: databases, Raft log, snapshots and backups.
    pub fn at_rest(&self) -> crate::at_rest::AtRest {
        self.at_rest.clone()
    }

    /// The stored form of a token secret.
    pub fn hash_secret(&self, secret: &str) -> String {
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(&self.token_hash).expect("any key length");
        mac.update(secret.as_bytes());
        hex(&mac.finalize().into_bytes())
    }

    /// Whether `secret` matches `stored`, compared in constant time.
    pub fn secret_matches(&self, secret: &str, stored: &str) -> bool {
        let Some(expected) = unhex(stored) else { return false };
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(&self.token_hash).expect("any key length");
        mac.update(secret.as_bytes());
        mac.verify_slice(&expected).is_ok()
    }
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect()
}

/// A freshly made token: the full string (shown once), its ID and its secret.
pub struct NewToken {
    pub token: String,
    pub token_id: String,
    pub secret: String,
}

pub fn mint_token() -> io::Result<NewToken> {
    let token_id = random_base62(TOKEN_ID_LEN)?;
    let secret = random_base62(TOKEN_SECRET_LEN)?;
    Ok(NewToken { token: format!("drp_{token_id}_{secret}"), token_id, secret })
}

/// Split `drp_<id>_<secret>`. `None` if it is not shaped like a token.
pub fn parse_token(token: &str) -> Option<(&str, &str)> {
    let rest = token.strip_prefix("drp_")?;
    let (id, secret) = rest.split_once('_')?;
    let ok = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_alphanumeric());
    (ok(id, TOKEN_ID_LEN) && ok(secret, TOKEN_SECRET_LEN)).then_some((id, secret))
}

/// Who is calling, once the token checked out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub token_id: String,
    pub workspace: u64,
    pub role: Role,
    pub agents: Vec<String>,
}

impl Principal {
    pub fn agent_scoped(&self) -> bool {
        !self.agents.is_empty()
    }
}

/// Why a token was refused. Logged in the node's audit chain; the caller is told only
/// "unauthorized", whatever the reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthFailure {
    Missing,
    Malformed,
    Unknown,
    WrongSecret,
    Revoked,
    Expired,
}

impl AuthFailure {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthFailure::Missing => "no token",
            AuthFailure::Malformed => "malformed token",
            AuthFailure::Unknown => "unknown token",
            AuthFailure::WrongSecret => "wrong secret",
            AuthFailure::Revoked => "revoked token",
            AuthFailure::Expired => "expired token",
        }
    }
}

/// Check a presented token against this node's replica of the system state.
/// Returns the token ID it named (if it parsed) with any failure, for the audit log.
pub fn authenticate(
    key: &ServerKey,
    sm: &GroupStateMachine,
    presented: Option<&str>,
    now_ms: u64,
) -> Result<Principal, (String, AuthFailure)> {
    let Some(presented) = presented else { return Err(("-".into(), AuthFailure::Missing)) };
    let Some((id, secret)) = parse_token(presented) else { return Err(("-".into(), AuthFailure::Malformed)) };
    let record: TokenRecord = match sm.token(id) {
        Ok(Some(r)) => r,
        _ => {
            // Spend the same work as a real check, so timing does not reveal which IDs exist.
            let _ = key.secret_matches(secret, &"0".repeat(64));
            return Err((id.to_string(), AuthFailure::Unknown));
        }
    };
    if !key.secret_matches(secret, &record.secret_hash) {
        return Err((id.to_string(), AuthFailure::WrongSecret));
    }
    if record.revoked {
        return Err((id.to_string(), AuthFailure::Revoked));
    }
    if record.expires_at_ms <= now_ms {
        return Err((id.to_string(), AuthFailure::Expired));
    }
    Ok(Principal { token_id: record.token_id, workspace: record.workspace, role: record.role, agents: record.agents })
}

/// What a call needs.
#[derive(Debug, Clone, Copy)]
pub enum Need<'a> {
    /// Read records, scans, transactions that only read.
    Read,
    /// Run these operations.
    Write(&'a [Op]),
    /// Read this agent's checkpoint.
    CheckpointRead(&'a str),
    /// Anything a valid client token may do (Info).
    AnyClient,
    /// Have every node keep a search index of a new kind (PrepareSearch): it costs
    /// memory on every node, so writers only.
    PrepareSearch,
    /// Operator calls (private listener).
    Operator,
}

/// Default deny: `Ok` only for what the role and scope allow.
pub fn authorize(p: &Principal, need: Need<'_>) -> Result<(), &'static str> {
    if matches!(need, Need::Operator) {
        return if p.role == Role::Operator { Ok(()) } else { Err("operator calls need an operator token") };
    }
    if p.role == Role::Operator || p.workspace == SYSTEM_WORKSPACE {
        return Err("an operator token is accepted on the private listener only");
    }
    if p.agent_scoped() {
        let in_scope = |agent: &str| p.agents.iter().any(|a| a == agent);
        return match need {
            Need::AnyClient => Ok(()),
            Need::CheckpointRead(agent) if in_scope(agent) => Ok(()),
            Need::Write(ops) => {
                for op in ops {
                    let ok = match op {
                        Op::Checkpoint { agent, .. } => in_scope(agent),
                        Op::TaskLease { worker, .. } | Op::TaskFinish { worker, .. } => in_scope(worker),
                        Op::Remember { owner, .. } => in_scope(owner),
                        _ => false,
                    };
                    if !ok {
                        return Err(
                            "an agent-scoped token may only write its agents' checkpoints, lease and finish tasks as them, and remember as them",
                        );
                    }
                }
                Ok(())
            }
            _ => Err("outside this agent-scoped token's agents"),
        };
    }
    match need {
        Need::AnyClient | Need::Read | Need::CheckpointRead(_) => Ok(()),
        Need::PrepareSearch => {
            if p.role < Role::Writer {
                return Err("a reader token cannot prepare a search index");
            }
            Ok(())
        }
        Need::Write(ops) => {
            if p.role < Role::Writer {
                return Err("a reader token cannot write");
            }
            if ops.iter().any(Op::is_system) {
                return Err("system operations are operator calls");
            }
            Ok(())
        }
        Need::Operator => unreachable!("handled above"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(role: Role, agents: &[&str]) -> Principal {
        Principal { token_id: "t".into(), workspace: 7, role, agents: agents.iter().map(|s| s.to_string()).collect() }
    }

    fn put() -> Op {
        Op::Put { collection: "c".into(), id: "a".into(), value: vec![] }
    }
    fn checkpoint(agent: &str) -> Op {
        Op::Checkpoint { agent: agent.into(), expected_version: 0, payload: vec![] }
    }
    fn lease(worker: &str) -> Op {
        Op::TaskLease { id: "t".into(), worker: worker.into(), ttl_ms: 1, intent: vec![] }
    }

    #[test]
    fn tokens_round_trip_and_wrong_secrets_fail() {
        let key = ServerKey::from_bytes(&[7u8; 32]);
        let t = mint_token().unwrap();
        let (id, secret) = parse_token(&t.token).unwrap();
        assert_eq!(id, t.token_id);
        let stored = key.hash_secret(secret);
        assert!(key.secret_matches(secret, &stored));
        let mut wrong = secret.to_string();
        wrong.replace_range(0..1, if wrong.starts_with('A') { "B" } else { "A" });
        assert!(!key.secret_matches(&wrong, &stored));
        // Another cluster's key does not accept the secret.
        assert!(!ServerKey::from_bytes(&[8u8; 32]).secret_matches(secret, &stored));
        assert!(parse_token("drp_short_x").is_none());
        assert!(parse_token(&t.token.replace("drp_", "drx_")).is_none());
        assert_ne!(mint_token().unwrap().token, t.token);
    }

    #[test]
    fn the_role_matrix_is_default_deny() {
        let reader = p(Role::Reader, &[]);
        let writer = p(Role::Writer, &[]);
        let admin = p(Role::Admin, &[]);
        let agent = p(Role::Writer, &["a1"]);
        let mut operator = p(Role::Operator, &[]);
        operator.workspace = 0;

        assert!(authorize(&reader, Need::Read).is_ok());
        assert!(authorize(&reader, Need::Write(&[put()])).is_err());
        assert!(authorize(&writer, Need::Write(&[put()])).is_ok());
        assert!(authorize(&admin, Need::Write(&[put()])).is_ok());
        assert!(authorize(&writer, Need::Operator).is_err());
        assert!(authorize(&admin, Need::Operator).is_err());

        assert!(authorize(&agent, Need::Write(&[checkpoint("a1"), lease("a1")])).is_ok());
        assert!(authorize(&agent, Need::Write(&[checkpoint("a2")])).is_err());
        assert!(authorize(&agent, Need::Write(&[lease("a2")])).is_err());
        assert!(authorize(&agent, Need::Write(&[put()])).is_err());
        assert!(authorize(&agent, Need::Write(&[checkpoint("a1"), put()])).is_err(), "one bad op refuses all");
        assert!(authorize(&agent, Need::Read).is_err());
        assert!(authorize(&agent, Need::CheckpointRead("a1")).is_ok());
        assert!(authorize(&agent, Need::CheckpointRead("a2")).is_err());

        assert!(authorize(&operator, Need::Operator).is_ok());
        assert!(authorize(&operator, Need::Read).is_err(), "operator tokens are not client tokens");
        assert!(authorize(&operator, Need::AnyClient).is_err());

        let sys = Op::TokenRevoke { token_id: "x".into() };
        assert!(authorize(&writer, Need::Write(&[sys])).is_err());
    }
}
