//! Status codes and the failure type used inside this crate.

use driply_types::Error;

/// Version of this C ABI (the major number). It changes only when an existing
/// function, structure or documented JSON shape changes incompatibly.
pub const DRIPLY_ABI_VERSION: u32 = 1;
/// Minor version: grows by one each time functions are added, so a caller can tell
/// whether a library has the functions it needs. 0: the first release. 1: secondary
/// indexes (`driply_index_*`), `driply_explain`, `driply_import` and
/// `driply_import_dry_run`. 2: search indexes (`driply_search_*`, `driply_search`),
/// search documents (`driply_document_*`), `driply_memory_put_embedded`,
/// `driply_memory_recall_with` and `driply_memory_context`. Back to 0 if
/// `DRIPLY_ABI_VERSION` ever changes.
pub const DRIPLY_ABI_MINOR: u32 = 2;

/// Success.
pub const DRIPLY_OK: i32 = 0;
/// A version check failed: compare-and-set mismatch, stale fencing token, lease held.
pub const DRIPLY_CONFLICT: i32 = 1;
/// A bad argument: null pointer, closed or wrong-kind handle, invalid UTF-8 or JSON,
/// malformed query or identifier, input over `DRIPLY_MAX_INPUT_LEN`.
pub const DRIPLY_INVALID_INPUT: i32 = 2;
/// Not permitted: wrong workspace, wrong or missing encryption key, collection not allowed.
pub const DRIPLY_UNAUTHORIZED: i32 = 3;
/// A bound was hit: storage quota, scan limit, writer queue.
pub const DRIPLY_QUOTA_EXHAUSTED: i32 = 4;
/// Stored bytes could not be decoded: the file is damaged or is not a database.
pub const DRIPLY_CORRUPTION: i32 = 5;
/// The operating system or the storage engine failed.
pub const DRIPLY_IO: i32 = 6;
/// A deadline passed: query timeout, or a transaction left idle too long.
pub const DRIPLY_CANCELLED: i32 = 7;
/// A bug inside DriplyDB was caught at the boundary (a Rust panic). Not one of the
/// engine's seven codes. The call did not complete; please report it.
pub const DRIPLY_INTERNAL: i32 = 99;

/// What went wrong, as it will be reported to the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fail {
    pub code: i32,
    pub message: String,
}

impl Fail {
    pub fn invalid(message: impl Into<String>) -> Fail {
        Fail { code: DRIPLY_INVALID_INPUT, message: message.into() }
    }
    pub fn internal(message: impl Into<String>) -> Fail {
        Fail { code: DRIPLY_INTERNAL, message: message.into() }
    }
    /// Turn the payload of a caught panic into a failure.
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
            Error::Conflict(_) => DRIPLY_CONFLICT,
            Error::InvalidInput(_) => DRIPLY_INVALID_INPUT,
            Error::Unauthorized(_) => DRIPLY_UNAUTHORIZED,
            Error::QuotaExhausted(_) => DRIPLY_QUOTA_EXHAUSTED,
            Error::Corruption(_) => DRIPLY_CORRUPTION,
            Error::Io(_) => DRIPLY_IO,
            Error::Cancelled(_) => DRIPLY_CANCELLED,
        };
        Fail { code, message: e.message().to_string() }
    }
}

/// The stable name of a status code, as `driply_types::Error::code()` spells it.
pub(crate) fn code_name(code: i32) -> &'static str {
    match code {
        DRIPLY_OK => "ok\0",
        DRIPLY_CONFLICT => "conflict\0",
        DRIPLY_INVALID_INPUT => "invalid_input\0",
        DRIPLY_UNAUTHORIZED => "unauthorized\0",
        DRIPLY_QUOTA_EXHAUSTED => "quota_exhausted\0",
        DRIPLY_CORRUPTION => "corruption\0",
        DRIPLY_IO => "io\0",
        DRIPLY_CANCELLED => "cancelled\0",
        DRIPLY_INTERNAL => "internal\0",
        _ => "unknown\0",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_engine_error_keeps_its_stable_name() {
        let all = [
            Error::Conflict("m".into()),
            Error::InvalidInput("m".into()),
            Error::Unauthorized("m".into()),
            Error::QuotaExhausted("m".into()),
            Error::Corruption("m".into()),
            Error::Io("m".into()),
            Error::Cancelled("m".into()),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for e in all {
            let fail = Fail::from(e.clone());
            assert_eq!(code_name(fail.code).trim_end_matches('\0'), e.code());
            assert_eq!(fail.message, "m");
            assert!((1..=7).contains(&fail.code));
            seen.insert(fail.code);
        }
        assert_eq!(seen.len(), 7, "seven errors, seven different codes");
    }
}
