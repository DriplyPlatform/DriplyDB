//! Failures as JavaScript sees them, and the reader for a call's arguments.

use driply_types::{Error, Value};
use std::collections::BTreeMap;

/// Status codes, the same numbers as the C ABI (docs/adr/0007-c-abi.md) so every SDK
/// reports the same code for the same failure. The JavaScript side turns them into
/// the stable names (`conflict`, `invalid_input`, ...).
pub const OK: u8 = 0;
pub const CONFLICT: u8 = 1;
pub const INVALID_INPUT: u8 = 2;
pub const UNAUTHORIZED: u8 = 3;
pub const QUOTA_EXHAUSTED: u8 = 4;
pub const CORRUPTION: u8 = 5;
pub const IO: u8 = 6;
pub const CANCELLED: u8 = 7;
/// A bug inside DriplyDB was caught (a Rust panic). Not one of the engine's codes.
pub const INTERNAL: u8 = 99;

#[derive(Debug, Clone)]
pub struct Fail {
    pub code: u8,
    pub message: String,
}

impl Fail {
    pub fn invalid(message: impl Into<String>) -> Fail {
        Fail { code: INVALID_INPUT, message: message.into() }
    }

    pub fn internal(message: impl Into<String>) -> Fail {
        Fail { code: INTERNAL, message: message.into() }
    }

    pub fn closed() -> Fail {
        Fail::invalid("the database is closed")
    }

    pub fn from_panic(payload: Box<dyn std::any::Any + Send>) -> Fail {
        let text = payload
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "no message".to_string());
        Fail::internal(format!("internal error (a bug in DriplyDB, please report it): {text}"))
    }
}

impl From<Error> for Fail {
    fn from(e: Error) -> Fail {
        let code = match &e {
            Error::Conflict(_) => CONFLICT,
            Error::InvalidInput(_) => INVALID_INPUT,
            Error::Unauthorized(_) => UNAUTHORIZED,
            Error::QuotaExhausted(_) => QUOTA_EXHAUSTED,
            Error::Corruption(_) => CORRUPTION,
            Error::Io(_) => IO,
            Error::Cancelled(_) => CANCELLED,
        };
        Fail { code, message: e.message().to_string() }
    }
}

pub type Result<T> = std::result::Result<T, Fail>;

/// The arguments of one call: a map read key by key. Every getter removes its key,
/// and `finish` refuses whatever is left, so a misspelt option is an error instead
/// of being silently ignored (the same rule as the C ABI's option objects).
pub struct Args {
    what: String,
    map: BTreeMap<String, Value>,
}

impl Args {
    pub fn new(what: impl Into<String>, v: Value) -> Result<Args> {
        let what = what.into();
        match v {
            Value::Map(map) => Ok(Args { what, map }),
            Value::Null => Ok(Args { what, map: BTreeMap::new() }),
            _ => Err(Fail::invalid(format!("{what}: expected an object"))),
        }
    }

    fn wrong(&self, key: &str, wanted: &str) -> Fail {
        Fail::invalid(format!("{}: \"{key}\" must be {wanted}", self.what))
    }

    /// The value under `key`; `undefined` and `null` both count as "not given".
    pub fn take(&mut self, key: &str) -> Option<Value> {
        match self.map.remove(key) {
            None | Some(Value::Null) => None,
            some => some,
        }
    }

    /// A stored value: given as is, `null` when left out.
    pub fn value(&mut self, key: &str) -> Value {
        self.map.remove(key).unwrap_or(Value::Null)
    }

    pub fn opt_str(&mut self, key: &str) -> Result<Option<String>> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s)),
            Some(_) => Err(self.wrong(key, "a string")),
        }
    }

    pub fn str(&mut self, key: &str) -> Result<String> {
        self.opt_str(key)?.ok_or_else(|| Fail::invalid(format!("{}: \"{key}\" is required", self.what)))
    }

    pub fn opt_u64(&mut self, key: &str) -> Result<Option<u64>> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::Int(i)) if i >= 0 => Ok(Some(i as u64)),
            Some(_) => Err(self.wrong(key, "a non-negative integer")),
        }
    }

    pub fn u64(&mut self, key: &str) -> Result<u64> {
        self.opt_u64(key)?.ok_or_else(|| Fail::invalid(format!("{}: \"{key}\" is required", self.what)))
    }

    pub fn opt_usize(&mut self, key: &str) -> Result<Option<usize>> {
        self.opt_u64(key)?.map(|n| usize::try_from(n).map_err(|_| self.wrong(key, "a smaller number"))).transpose()
    }

    pub fn opt_u32(&mut self, key: &str) -> Result<Option<u32>> {
        self.opt_u64(key)?.map(|n| u32::try_from(n).map_err(|_| self.wrong(key, "a smaller number"))).transpose()
    }

    pub fn opt_f64(&mut self, key: &str) -> Result<Option<f64>> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::Float(f)) => Ok(Some(f)),
            Some(Value::Int(i)) => Ok(Some(i as f64)),
            Some(_) => Err(self.wrong(key, "a number")),
        }
    }

    pub fn opt_bool(&mut self, key: &str) -> Result<Option<bool>> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::Bool(b)) => Ok(Some(b)),
            Some(_) => Err(self.wrong(key, "true or false")),
        }
    }

    pub fn opt_strings(&mut self, key: &str) -> Result<Option<Vec<String>>> {
        let Some(v) = self.take(key) else { return Ok(None) };
        let Value::List(items) = v else { return Err(self.wrong(key, "a list of strings")) };
        items
            .into_iter()
            .map(|item| match item {
                Value::Str(s) => Ok(s),
                _ => Err(self.wrong(key, "a list of strings")),
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    pub fn opt_map(&mut self, key: &str) -> Result<Option<BTreeMap<String, Value>>> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::Map(m)) => Ok(Some(m)),
            Some(_) => Err(self.wrong(key, "an object")),
        }
    }

    pub fn opt_args(&mut self, key: &str) -> Result<Option<Args>> {
        let what = format!("{}.{key}", self.what);
        self.opt_map(key).map(|m| m.map(|map| Args { what, map }))
    }

    pub fn finish(self) -> Result<()> {
        match self.map.keys().next() {
            None => Ok(()),
            Some(key) => Err(Fail::invalid(format!("{}: unknown key \"{key}\"", self.what))),
        }
    }
}
